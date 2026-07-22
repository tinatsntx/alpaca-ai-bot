from __future__ import annotations

import tempfile
import unittest
from datetime import date, datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from alpaca_bot.dashboard import DashboardState
from alpaca_bot.evaluation_runner import EvaluationRunnerError
from alpaca_bot.live_dashboard import (
    _evaluation_projection,
    _hybrid_market_projection,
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


if __name__ == "__main__":
    unittest.main()
