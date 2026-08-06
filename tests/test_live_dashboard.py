from __future__ import annotations

import tempfile
import unittest
from datetime import date, datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from alpaca_bot.dashboard import DashboardState
from alpaca_bot.dynamic_watchlist import DynamicWatchlistError
from alpaca_bot.evaluation_runner import EvaluationRunnerError
from alpaca_bot.live_dashboard import (
    _evaluation_projection,
    _hybrid_market_projection,
    _premarket_watchlist_projection,
    build_live_state,
    main,
)
from alpaca_bot.production_session_market_data import ProductionSessionMarketDataError


class LiveDashboardTests(unittest.TestCase):
    def test_state_refreshes_the_local_projection_each_time(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            with patch(
                "alpaca_bot.live_dashboard._status_payload",
                side_effect=[{"sequence": 1}, {"sequence": 2}, {"sequence": 3}],
            ) as loader:
                state = build_live_state(root)
                first = state.sanitized()
                second = state.sanitized()

        self.assertEqual(2, first["sequence"])
        self.assertEqual(3, second["sequence"])
        self.assertEqual(3, loader.call_count)
        loader.assert_called_with(root.resolve())

    def test_snapshot_only_never_constructs_a_server(self) -> None:
        state = DashboardState({"sequence": 1})
        with (
            patch("alpaca_bot.live_dashboard.build_live_state", return_value=state),
            patch("alpaca_bot.live_dashboard.build_server") as server,
            patch("builtins.print"),
        ):
            self.assertEqual(0, main(["--snapshot-only"]))
        server.assert_not_called()

    def test_installed_server_displays_drafts_without_runtime_apply_authority(self) -> None:
        state = DashboardState({"sequence": 1})
        fake_server = SimpleNamespace(
            server_address=("127.0.0.1", 8765),
            serve_forever=Mock(),
            server_close=Mock(),
        )
        with (
            patch("alpaca_bot.live_dashboard.build_live_state", return_value=state),
            patch(
                "alpaca_bot.live_dashboard.build_server",
                return_value=(fake_server, "unused", "unused"),
            ) as build,
            patch("builtins.print") as emit,
        ):
            self.assertEqual(0, main([]))

        self.assertFalse(build.call_args.kwargs["allow_controls"])
        self.assertIsNotNone(build.call_args.kwargs["approvals"])
        startup = emit.call_args.args[0]
        self.assertIn('"controls_enabled":false', startup)
        self.assertIn('"health_protocol":"AAB4_DASHBOARD_HEALTH_V1"', startup)
        self.assertIn('"status":"SERVING_LIVE_DRAFT_QUEUE_READ_ONLY"', startup)
        fake_server.serve_forever.assert_called_once_with(poll_interval=0.25)
        fake_server.server_close.assert_called_once_with()

    def test_verified_hybrid_health_is_projected_without_secret_material(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            health_path = root / "session_market_data" / "latest_health.json"
            health_path.parent.mkdir()
            health_path.write_text("{}", encoding="utf-8")
            health = SimpleNamespace(
                mode="HYBRID_BAR_STREAM_REST_REPAIR",
                stream_ready=True,
                session_date=date(2026, 7, 21),
                stream_status="RUNNING",
                decision_authority="STREAM_CACHE_WITH_BOUNDED_IEX_REST_REPAIR",
                quote_authority="FIXED_ORIGIN_IEX_REST",
                connection_evidence_level="SDK_ATTEMPT_ONLY",
                startup_bound=True,
                degraded_reason=None,
                observed_at_utc=datetime(2026, 7, 21, 14, 1, 5, tzinfo=timezone.utc),
                per_symbol_freshness=(
                    SimpleNamespace(
                        bar_last_received_at_utc=datetime(
                            2026, 7, 21, 14, 1, tzinfo=timezone.utc
                        )
                    ),
                ),
            )
            with patch(
                "alpaca_bot.live_dashboard.load_verified_hybrid_health",
                return_value=health,
            ):
                projection = _hybrid_market_projection(root)

        self.assertIsNotNone(projection)
        assert projection is not None
        self.assertEqual("STREAM_ASSISTED", projection["feed_status"])
        self.assertEqual("2026-07-21", projection["session"])
        self.assertEqual(5.0, projection["data_freshness"]["age_seconds"])
        self.assertNotIn("specification_sha256", projection)
        self.assertNotIn("manifest_byte_sha256", projection)

    def test_invalid_hybrid_health_is_visible_but_does_not_break_dashboard(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            health_path = root / "session_market_data" / "latest_health.json"
            health_path.parent.mkdir()
            health_path.write_text("{}", encoding="utf-8")
            with patch(
                "alpaca_bot.live_dashboard.load_verified_hybrid_health",
                side_effect=ProductionSessionMarketDataError("private detail"),
            ):
                projection = _hybrid_market_projection(root)

        self.assertIsNotNone(projection)
        assert projection is not None
        self.assertEqual("HEALTH_EVIDENCE_INVALID", projection["feed_status"])
        self.assertNotIn("private detail", str(projection))

    def test_verified_premarket_watchlist_is_narrowly_projected(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            latest = root / "research" / "dynamic_watchlists" / "latest.json"
            latest.parent.mkdir(parents=True)
            latest.write_text("{}", encoding="utf-8")
            verified = {
                "schema_version": "dynamic-catalyst-watchlist-v1",
                "status": "FROZEN",
                "authority": "SHADOW_ONLY",
                "edge_claim": "NO_EDGE_CLAIM",
                "artifact_sha256": "a" * 64,
                "session_date": "2026-07-22",
                "premarket_observation_start_utc": "2026-07-22T08:00:00Z",
                "watchlist_cutoff_utc": "2026-07-22T13:25:00Z",
                "watchlist_valid_from_utc": "2026-07-22T13:25:00Z",
                "watchlist_expires_at_utc": "2026-07-22T20:00:00Z",
                "base_universe_count": 200,
                "eligible_count": 6,
                "final_watchlist_count": 5,
                "final_top_five_symbols": ["AAPL"],
                "rejection_counts_by_reason": {"PRICE_BELOW_MINIMUM": 12},
                "entitlement": {
                    "market_data_plan": "BASIC",
                    "real_time_equity_feed": "IEX",
                    "websocket_symbol_limit": 30,
                    "screener_access": "VERIFIED",
                    "news_access": "VERIFIED",
                    "historical_limitations": "LATEST_15_MINUTES_UNAVAILABLE",
                    "observed_at_utc": "2026-07-22T13:20:00Z",
                    "scanner_data_status": "IEX_ONLY",
                    "promotion_eligibility": "INELIGIBLE_DATA_COVERAGE",
                },
                "candidates": [
                    {
                        "selected": True,
                        "rank": 1,
                        "symbol": "AAPL",
                        "feed": "IEX",
                        "prior_official_close": "100",
                        "premarket_reference_price": "105",
                        "premarket_gap_pct": "5",
                        "premarket_share_volume": "200000",
                        "premarket_dollar_volume": "21000000",
                        "same_time_premarket_rvol_20": "2",
                        "atr_pct_20": "2.4",
                        "spread_bps_at_cutoff": "9.5",
                        "catalyst": {
                            "event_type": "RAISED_GUIDANCE",
                            "materiality": "3",
                            "source_tier": 1,
                            "first_available_at_utc": "2026-07-22T13:20:00Z",
                            "headline_hash": "b" * 64,
                            "contradiction_status": "CLEAR",
                            "manipulation_risk": "LOW",
                            "source_name": "must not be projected",
                        },
                        "sector": "TECHNOLOGY",
                        "concentration_cluster": "TECHNOLOGY",
                        "shadow_outcome": "NOT_YET_SCORED",
                        "no_trade_reason": None,
                        "rejection_reasons": [],
                        "raw_provider_payload": "must not be projected",
                    }
                ],
                "execution_authority": {
                    "individual_stock_paper_orders": "DISABLED",
                    "gap_down_execution": "DISABLED_RESEARCH_ONLY",
                    "live_money": "STRUCTURALLY_FORBIDDEN",
                    "broker_clients": 0,
                    "order_intents": 0,
                    "client_order_ids": 0,
                    "submissions": 0,
                    "cancellations": 0,
                    "replacements": 0,
                    "position_mutations": 0,
                },
            }
            with patch(
                "alpaca_bot.live_dashboard.load_latest_watchlist",
                return_value=verified,
            ):
                projection = _premarket_watchlist_projection(root)

        self.assertIsNotNone(projection)
        assert projection is not None
        self.assertEqual("FROZEN", projection["status"])
        self.assertEqual("IEX", projection["feed"])
        self.assertEqual(1, projection["retained_eligible_count"])
        self.assertEqual("AAPL", projection["candidates"][0]["symbol"])
        self.assertEqual(0, projection["execution_authority"]["broker_clients"])
        self.assertNotIn("raw_provider_payload", str(projection))
        self.assertNotIn("must not be projected", str(projection))

    def test_provider_scan_supplies_the_full_dashboard_denominator(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            watchlist_pointer = (
                root / "research" / "dynamic_watchlists" / "latest.json"
            )
            provider_pointer = (
                root / "research" / "dynamic_provider_scans" / "latest.json"
            )
            watchlist_pointer.parent.mkdir(parents=True)
            provider_pointer.parent.mkdir(parents=True)
            watchlist_pointer.write_text("{}", encoding="utf-8")
            provider_pointer.write_text("{}", encoding="utf-8")
            watchlist = {
                "schema_version": "dynamic-catalyst-watchlist-v1",
                "status": "FROZEN",
                "authority": "SHADOW_ONLY",
                "edge_claim": "NO_EDGE_CLAIM",
                "artifact_sha256": "a" * 64,
                "session_date": "2026-07-22",
                "premarket_observation_start_utc": "2026-07-22T08:00:00Z",
                "watchlist_cutoff_utc": "2026-07-22T13:25:00Z",
                "watchlist_valid_from_utc": "2026-07-22T13:25:00Z",
                "watchlist_expires_at_utc": "2026-07-22T20:00:00Z",
                "base_universe_count": 1,
                "eligible_count": 1,
                "final_watchlist_count": 1,
                "final_top_five_symbols": ["AAPL"],
                "rejection_counts_by_reason": {},
                "entitlement": {
                    "market_data_plan": "BASIC",
                    "real_time_equity_feed": "IEX",
                    "scanner_data_status": "IEX_ONLY",
                    "promotion_eligibility": "INELIGIBLE_DATA_COVERAGE",
                },
                "candidates": [],
                "execution_authority": {
                    "individual_stock_paper_orders": "DISABLED",
                    "live_money": "STRUCTURALLY_FORBIDDEN",
                    "broker_clients": 0,
                },
            }
            provider_audit = {
                "status": "COMPLETED",
                "session_date": "2026-07-22",
                "watchlist_artifact_sha256": "a" * 64,
                "reason_codes": ["PROVIDER_SCAN_FROZEN_SHADOW_ONLY"],
                "evidence_classification": "CONTRACT_ONLY_INJECTED",
                "capture_architecture": "INJECTED_DETERMINISTIC_COMPOSITION",
                "cutoff_capture_complete": False,
                "full_denominator": {
                    "base_universe_count": 2,
                    "observation_count": 1,
                    "scanner_rejection_counts_by_reason": {
                        "EXCHANGE_NOT_APPROVED": 1,
                        "NOT_TRADABLE": 1,
                    },
                    "watchlist_rejection_counts_by_reason": {},
                },
            }
            with (
                patch(
                    "alpaca_bot.live_dashboard.load_latest_watchlist",
                    return_value=watchlist,
                ),
                patch(
                    "alpaca_bot.live_dashboard.load_latest_provider_scan_audit",
                    return_value=SimpleNamespace(
                        audit=provider_audit,
                        artifact_sha256="b" * 64,
                    ),
                ),
            ):
                projection = _premarket_watchlist_projection(root)

        self.assertIsNotNone(projection)
        assert projection is not None
        self.assertEqual(2, projection["base_universe_count"])
        self.assertEqual(1, projection["observation_count"])
        self.assertEqual(
            "PROVIDER_SCAN_FULL_ACTIVE_ASSET_DENOMINATOR",
            projection["denominator_source"],
        )
        self.assertEqual(
            {"EXCHANGE_NOT_APPROVED": 1, "NOT_TRADABLE": 1},
            projection["rejection_counts_by_reason"],
        )

    def test_newer_blocked_provider_scan_supersedes_stale_watchlist(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            watchlist_pointer = (
                root / "research" / "dynamic_watchlists" / "latest.json"
            )
            provider_pointer = (
                root / "research" / "dynamic_provider_scans" / "latest.json"
            )
            watchlist_pointer.parent.mkdir(parents=True)
            provider_pointer.parent.mkdir(parents=True)
            watchlist_pointer.write_text("{}", encoding="utf-8")
            provider_pointer.write_text("{}", encoding="utf-8")
            stale_watchlist = {
                "session_date": "2026-07-21",
                "artifact_sha256": "a" * 64,
            }
            blocked_audit = {
                "status": "BLOCKED",
                "session_date": "2026-07-22",
                "watchlist_cutoff_utc": "2026-07-22T13:25:00Z",
                "reason_codes": [
                    "CAUSAL_CUTOFF_CAPTURE_ARCHITECTURE_NOT_IMPLEMENTED"
                ],
                "evidence_classification": "OBSERVED_PROVIDER_READ_ONLY",
                "capture_architecture": "SEQUENTIAL_ON_DEMAND_REST",
                "cutoff_capture_complete": False,
                "full_denominator": {
                    "base_universe_count": 0,
                    "observation_count": 0,
                    "scanner_rejection_counts_by_reason": {},
                    "watchlist_rejection_counts_by_reason": {},
                },
                "entitlement": {
                    "market_data_plan": "BASIC",
                    "real_time_equity_feed": "IEX",
                    "scanner_data_status": "IEX_ONLY",
                    "promotion_eligibility": "INELIGIBLE_DATA_COVERAGE",
                },
                "execution_authority": {
                    "individual_stock_paper_orders": "DISABLED",
                    "live_money": "STRUCTURALLY_FORBIDDEN",
                    "broker_clients_created": 0,
                    "order_intents_created": 0,
                    "client_order_ids_created": 0,
                    "orders_submitted": 0,
                    "orders_canceled": 0,
                    "orders_replaced": 0,
                    "position_mutations": 0,
                },
            }
            with (
                patch(
                    "alpaca_bot.live_dashboard.load_latest_watchlist",
                    return_value=stale_watchlist,
                ),
                patch(
                    "alpaca_bot.live_dashboard.load_latest_provider_scan_audit",
                    return_value=SimpleNamespace(
                        audit=blocked_audit,
                        artifact_sha256="b" * 64,
                    ),
                ),
            ):
                projection = _premarket_watchlist_projection(root)

        self.assertIsNotNone(projection)
        assert projection is not None
        self.assertEqual("BLOCKED", projection["status"])
        self.assertIsNone(projection["artifact_sha256"])
        self.assertEqual([], projection["candidates"])
        self.assertEqual(
            ["CAUSAL_CUTOFF_CAPTURE_ARCHITECTURE_NOT_IMPLEMENTED"],
            projection["provider_scan_reason_codes"],
        )

    def test_same_session_blocked_provider_does_not_hide_cohort_capture(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            for relative in (
                Path("research/dynamic_provider_scans/latest.json"),
                Path("research/dynamic_cohort_captures/latest.json"),
            ):
                path = root / relative
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text("{}", encoding="utf-8")
            blocked_audit = {
                "status": "BLOCKED",
                "session_date": "2026-07-22",
                "watchlist_cutoff_utc": "2026-07-22T13:25:00Z",
                "reason_codes": [
                    "CAUSAL_CUTOFF_CAPTURE_ARCHITECTURE_NOT_IMPLEMENTED"
                ],
            }
            cohort = {
                "status": "CAPTURE_FROZEN_SHADOW_ONLY",
                "authority": "SHADOW_ONLY",
                "edge_claim": "NO_EDGE_CLAIM",
                "v10_watchlist_status": "NO_WATCHLIST",
                "capture_shortlist_is_full_v10_watchlist": False,
                "session_date": "2026-07-22",
                "base_universe_count": 30,
                "observation_count": 30,
                "capture_shortlist_count": 0,
                "capture_shortlist_top_five_symbols": [],
                "capture_shortlist_classification": (
                    "PRELIMINARY_CAPTURE_ONLY"
                ),
                "reason_codes": ["CAPTURE_FROZEN_SHADOW_ONLY"],
                "cutoff_capture_complete": True,
                "candidates": [],
                "execution_authority": {
                    "individual_stock_paper_orders": "DISABLED",
                    "live_money": "STRUCTURALLY_FORBIDDEN",
                    "broker_clients_created": 0,
                    "order_intents_created": 0,
                    "client_order_ids_created": 0,
                    "orders_submitted": 0,
                    "orders_canceled": 0,
                    "orders_replaced": 0,
                    "position_mutations": 0,
                },
            }
            with (
                patch(
                    "alpaca_bot.live_dashboard.load_latest_provider_scan_audit",
                    return_value=SimpleNamespace(
                        audit=blocked_audit,
                        artifact_sha256="b" * 64,
                    ),
                ),
                patch(
                    "alpaca_bot.live_dashboard.load_latest_cohort_capture",
                    return_value=SimpleNamespace(
                        document=cohort,
                        artifact_sha256="c" * 64,
                    ),
                ),
            ):
                projection = _premarket_watchlist_projection(root)

        self.assertIsNotNone(projection)
        assert projection is not None
        self.assertEqual("CAPTURE_FROZEN_SHADOW_ONLY", projection["status"])
        self.assertEqual(30, projection["base_universe_count"])
        self.assertEqual("c" * 64, projection["artifact_sha256"])
        self.assertIsNone(projection["provider_scan_artifact_sha256"])

    def test_same_session_full_v10_watchlist_remains_stronger_than_cohort(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            for relative in (
                Path("research/dynamic_watchlists/latest.json"),
                Path("research/dynamic_provider_scans/latest.json"),
                Path("research/dynamic_cohort_captures/latest.json"),
            ):
                path = root / relative
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text("{}", encoding="utf-8")
            watchlist = {
                "schema_version": "dynamic-catalyst-watchlist-v1",
                "status": "FROZEN",
                "authority": "SHADOW_ONLY",
                "edge_claim": "NO_EDGE_CLAIM",
                "artifact_sha256": "a" * 64,
                "session_date": "2026-07-22",
                "base_universe_count": 200,
                "eligible_count": 1,
                "final_watchlist_count": 1,
                "final_top_five_symbols": ["AAPL"],
                "rejection_counts_by_reason": {},
                "entitlement": {
                    "market_data_plan": "BASIC",
                    "real_time_equity_feed": "IEX",
                    "scanner_data_status": "IEX_ONLY",
                    "promotion_eligibility": "INELIGIBLE_DATA_COVERAGE",
                },
                "candidates": [],
                "execution_authority": {
                    "individual_stock_paper_orders": "DISABLED",
                    "live_money": "STRUCTURALLY_FORBIDDEN",
                    "broker_clients": 0,
                },
            }
            blocked_audit = {
                "status": "BLOCKED",
                "session_date": "2026-07-22",
                "reason_codes": [
                    "CAUSAL_CUTOFF_CAPTURE_ARCHITECTURE_NOT_IMPLEMENTED"
                ],
            }
            cohort = {
                "status": "CAPTURE_FROZEN_SHADOW_ONLY",
                "authority": "SHADOW_ONLY",
                "edge_claim": "NO_EDGE_CLAIM",
                "v10_watchlist_status": "NO_WATCHLIST",
                "capture_shortlist_is_full_v10_watchlist": False,
                "session_date": "2026-07-22",
                "base_universe_count": 30,
                "observation_count": 30,
                "capture_shortlist_count": 0,
                "capture_shortlist_top_five_symbols": [],
                "reason_codes": ["CAPTURE_FROZEN_SHADOW_ONLY"],
                "candidates": [],
                "execution_authority": {
                    "individual_stock_paper_orders": "DISABLED",
                    "live_money": "STRUCTURALLY_FORBIDDEN",
                },
            }
            with (
                patch(
                    "alpaca_bot.live_dashboard.load_latest_watchlist",
                    return_value=watchlist,
                ),
                patch(
                    "alpaca_bot.live_dashboard.load_latest_provider_scan_audit",
                    return_value=SimpleNamespace(
                        audit=blocked_audit,
                        artifact_sha256="b" * 64,
                    ),
                ),
                patch(
                    "alpaca_bot.live_dashboard.load_latest_cohort_capture",
                    return_value=SimpleNamespace(
                        document=cohort,
                        artifact_sha256="c" * 64,
                    ),
                ),
            ):
                projection = _premarket_watchlist_projection(root)

        self.assertIsNotNone(projection)
        assert projection is not None
        self.assertEqual("FROZEN", projection["status"])
        self.assertEqual(["AAPL"], projection["final_top_five_symbols"])
        self.assertEqual("a" * 64, projection["artifact_sha256"])
        self.assertIsNone(projection["provider_scan_artifact_sha256"])

    def test_same_session_completed_provider_without_watchlist_is_not_hidden_by_cohort(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            for relative in (
                Path("research/dynamic_provider_scans/latest.json"),
                Path("research/dynamic_cohort_captures/latest.json"),
            ):
                path = root / relative
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text("{}", encoding="utf-8")
            completed_audit = {
                "status": "COMPLETED",
                "session_date": "2026-07-22",
                "watchlist_artifact_sha256": "a" * 64,
            }
            cohort = {
                "status": "CAPTURE_FROZEN_SHADOW_ONLY",
                "authority": "SHADOW_ONLY",
                "edge_claim": "NO_EDGE_CLAIM",
                "v10_watchlist_status": "NO_WATCHLIST",
                "capture_shortlist_is_full_v10_watchlist": False,
                "session_date": "2026-07-22",
                "base_universe_count": 30,
                "observation_count": 30,
                "capture_shortlist_count": 0,
                "capture_shortlist_top_five_symbols": [],
                "reason_codes": ["CAPTURE_FROZEN_SHADOW_ONLY"],
                "candidates": [],
                "execution_authority": {
                    "individual_stock_paper_orders": "DISABLED",
                    "live_money": "STRUCTURALLY_FORBIDDEN",
                },
            }
            with (
                patch(
                    "alpaca_bot.live_dashboard.load_latest_provider_scan_audit",
                    return_value=SimpleNamespace(
                        audit=completed_audit,
                        artifact_sha256="b" * 64,
                    ),
                ),
                patch(
                    "alpaca_bot.live_dashboard.load_latest_cohort_capture",
                    return_value=SimpleNamespace(
                        document=cohort,
                        artifact_sha256="c" * 64,
                    ),
                ),
            ):
                projection = _premarket_watchlist_projection(root)

        self.assertIsNotNone(projection)
        assert projection is not None
        self.assertEqual("EVIDENCE_INVALID", projection["status"])
        self.assertNotEqual("c" * 64, projection["artifact_sha256"])

    def test_completed_provider_scan_must_match_watchlist_hash(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            for relative in (
                Path("research/dynamic_watchlists/latest.json"),
                Path("research/dynamic_provider_scans/latest.json"),
            ):
                path = root / relative
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text("{}", encoding="utf-8")
            with (
                patch(
                    "alpaca_bot.live_dashboard.load_latest_watchlist",
                    return_value={
                        "session_date": "2026-07-22",
                        "artifact_sha256": "a" * 64,
                    },
                ),
                patch(
                    "alpaca_bot.live_dashboard.load_latest_provider_scan_audit",
                    return_value=SimpleNamespace(
                        artifact_sha256="c" * 64,
                        audit={
                            "status": "COMPLETED",
                            "session_date": "2026-07-22",
                            "watchlist_artifact_sha256": "b" * 64,
                        },
                    ),
                ),
            ):
                projection = _premarket_watchlist_projection(root)

        self.assertIsNotNone(projection)
        assert projection is not None
        self.assertEqual("EVIDENCE_INVALID", projection["status"])

    def test_invalid_premarket_watchlist_is_visible_without_error_detail(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            latest = root / "research" / "dynamic_watchlists" / "latest.json"
            latest.parent.mkdir(parents=True)
            latest.write_text("{}", encoding="utf-8")
            with patch(
                "alpaca_bot.live_dashboard.load_latest_watchlist",
                side_effect=DynamicWatchlistError("private provider response"),
            ):
                projection = _premarket_watchlist_projection(root)

        self.assertIsNotNone(projection)
        assert projection is not None
        self.assertEqual("EVIDENCE_INVALID", projection["status"])
        self.assertEqual(
            "INELIGIBLE_EVIDENCE_INVALID",
            projection["entitlement"]["promotion_eligibility"],
        )
        self.assertNotIn("private provider response", str(projection))

    def test_missing_premarket_watchlist_is_not_invalid(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            with patch(
                "alpaca_bot.live_dashboard.load_latest_watchlist"
            ) as loader:
                projection = _premarket_watchlist_projection(Path(temporary))

        self.assertIsNone(projection)
        loader.assert_not_called()

    def test_directory_at_premarket_pointer_is_invalid_not_absent(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            latest = root / "research" / "dynamic_watchlists" / "latest.json"
            latest.mkdir(parents=True)

            projection = _premarket_watchlist_projection(root)

        self.assertIsNotNone(projection)
        assert projection is not None
        self.assertEqual("EVIDENCE_INVALID", projection["status"])

    def test_verified_evaluation_bundle_is_projected_read_only(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            latest = root / "research" / "evaluations" / "latest.json"
            latest.parent.mkdir(parents=True)
            latest.write_text("{}", encoding="utf-8")
            verified = SimpleNamespace(
                gate_result="FAIL_TO_ADVANCE",
                artifact_sha256="a" * 64,
                bundle_sha256="b" * 64,
                input_manifest_sha256="c" * 64,
                evaluator_implementation_sha256="d" * 64,
            )
            with patch(
                "alpaca_bot.live_dashboard.load_latest_evaluation",
                return_value=verified,
            ):
                projection = _evaluation_projection(root)

        self.assertIsNotNone(projection)
        assert projection is not None
        self.assertEqual("AVAILABLE", projection["status"])
        self.assertEqual("FAIL_TO_ADVANCE", projection["gate_result"])
        self.assertEqual("NO_EDGE_CLAIM", projection["edge_claim"])
        self.assertEqual("SHADOW_ONLY", projection["adaptive_model_authority"])
        self.assertFalse(projection["automatic_promotion"])
        self.assertEqual("a" * 64, projection["artifact_sha256"])
        self.assertEqual("b" * 64, projection["bundle_sha256"])
        self.assertEqual("c" * 64, projection["input_manifest_sha256"])
        self.assertEqual(
            "d" * 64, projection["evaluator_implementation_sha256"]
        )

    def test_invalid_evaluation_pointer_is_visible_without_error_detail(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            latest = root / "research" / "evaluations" / "latest.json"
            latest.parent.mkdir(parents=True)
            latest.write_text("{}", encoding="utf-8")
            with patch(
                "alpaca_bot.live_dashboard.load_latest_evaluation",
                side_effect=EvaluationRunnerError("BROKEN", "private detail"),
            ):
                projection = _evaluation_projection(root)

        self.assertIsNotNone(projection)
        assert projection is not None
        self.assertEqual("EVIDENCE_INVALID", projection["status"])
        self.assertEqual("FAIL_TO_ADVANCE", projection["gate_result"])
        self.assertEqual("NO_EDGE_CLAIM", projection["edge_claim"])
        self.assertEqual("SHADOW_ONLY", projection["adaptive_model_authority"])
        self.assertFalse(projection["automatic_promotion"])
        self.assertIsNone(projection["artifact_sha256"])
        self.assertIsNone(projection["bundle_sha256"])
        self.assertIsNone(projection["input_manifest_sha256"])
        self.assertIsNone(projection["evaluator_implementation_sha256"])
        self.assertNotIn("private detail", str(projection))

    def test_directory_at_latest_pointer_is_invalid_not_absent(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            latest = root / "research" / "evaluations" / "latest.json"
            latest.mkdir(parents=True)

            projection = _evaluation_projection(root)

        self.assertIsNotNone(projection)
        assert projection is not None
        self.assertEqual("EVIDENCE_INVALID", projection["status"])
        self.assertEqual("FAIL_TO_ADVANCE", projection["gate_result"])

    def test_symlink_at_latest_pointer_is_invalid_when_supported(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            target = root / "target.json"
            target.write_text("{}", encoding="utf-8")
            latest = root / "research" / "evaluations" / "latest.json"
            latest.parent.mkdir(parents=True)
            try:
                latest.symlink_to(target)
            except OSError:
                self.skipTest("this Windows process cannot create symlinks")

            projection = _evaluation_projection(root)

        self.assertIsNotNone(projection)
        assert projection is not None
        self.assertEqual("EVIDENCE_INVALID", projection["status"])

    def test_linked_state_root_never_reads_target_artifacts(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            with (
                patch(
                    "alpaca_bot.live_dashboard._path_has_link_component",
                    return_value=True,
                ),
                patch("alpaca_bot.live_dashboard._status_payload") as status,
            ):
                state = build_live_state(root)
                snapshot = state.sanitized()

        status.assert_not_called()
        self.assertEqual("EVIDENCE_INVALID", snapshot["status"])
        self.assertEqual(
            "EVIDENCE_INVALID", snapshot["evaluation"]["status"]
        )
        self.assertEqual(
            "EVIDENCE_INVALID", snapshot["premarket_watchlist"]["status"]
        )


if __name__ == "__main__":
    unittest.main()
