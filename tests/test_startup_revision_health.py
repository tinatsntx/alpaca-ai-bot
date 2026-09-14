from __future__ import annotations

import asyncio
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from alpaca_bot.data import canonical_sha256
from alpaca_bot.percent_equity_risk import paper_canary_policy
from alpaca_bot.production_session_market_data import load_verified_hybrid_health
from alpaca_bot.session_market_stream import SessionBarRevision
from tests.test_production_session_market_data import (
    OPEN,
    SESSION,
    MutableClock,
    make_bar,
    make_coordinator,
)


class StartupRevisionHealthTests(unittest.TestCase):
    def _create_stream_quarantine(self, root: Path, *, run_id: str):
        clock = MutableClock(OPEN + timedelta(minutes=2, seconds=1))
        coordinator, _rest, _risk, _market, streams = make_coordinator(root, clock)
        coordinator.capture_and_persist_startup(SESSION, paper_canary_policy())
        coordinator.closed_bars(
            "SPY",
            session=SESSION,
            as_of_utc=clock(),
            run_id=run_id,
        )
        self.assertTrue(streams.created.wait(1))
        self.assertTrue(streams.adapters[0].running.wait(1))

        incoming = replace(
            make_bar(0, "SPY"),
            event_id="private-provider-payload-marker",
            volume=Decimal("1001"),
        )
        asyncio.run(streams.adapters[0].on_bar(incoming))
        generation = coordinator._generation
        self.assertIsNotNone(generation)
        assert generation is not None
        evidence = generation.buffer.bar_revision_evidence("SPY")
        self.assertIsNotNone(evidence)
        assert evidence is not None
        return coordinator, canonical_sha256(evidence)

    def _assert_persisted_quarantine_health(self, coordinator) -> None:
        health = load_verified_hybrid_health(coordinator.health_artifact_path)
        self.assertTrue(health.degraded)
        self.assertEqual(
            "BAR_REVISION_SESSION_QUARANTINED",
            health.degraded_reason,
        )
        self.assertEqual("BAR_REVISION_NO_TRADE", health.last_error_code)
        artifact = coordinator.health_artifact_path.read_text(encoding="utf-8")
        self.assertNotIn("private-provider-payload-marker", artifact)
        self.assertNotIn("raw_provider_payload", artifact)

    def test_stream_revision_closed_bars_persists_typed_health_through_close(
        self,
    ) -> None:
        with TemporaryDirectory() as temporary:
            coordinator, quarantine_sha256 = self._create_stream_quarantine(
                Path(temporary),
                run_id="stream-revision-health-run",
            )
            try:
                with self.assertRaises(SessionBarRevision) as caught:
                    coordinator.closed_bars(
                        "SPY",
                        session=SESSION,
                        as_of_utc=OPEN + timedelta(minutes=2, seconds=1),
                        run_id="stream-revision-health-run",
                    )
                self.assertEqual(
                    quarantine_sha256,
                    caught.exception.quarantine_sha256,
                )
                self._assert_persisted_quarantine_health(coordinator)
            finally:
                coordinator.close()

            self._assert_persisted_quarantine_health(coordinator)

    def test_final_integrity_fence_persists_typed_health_through_close(self) -> None:
        with TemporaryDirectory() as temporary:
            coordinator, quarantine_sha256 = self._create_stream_quarantine(
                Path(temporary),
                run_id="final-revision-health-run",
            )
            try:
                with self.assertRaises(SessionBarRevision) as caught:
                    coordinator.require_symbol_data_integrity(
                        run_id="final-revision-health-run",
                        session=SESSION,
                        symbol="SPY",
                    )
                self.assertEqual(
                    quarantine_sha256,
                    caught.exception.quarantine_sha256,
                )
                self._assert_persisted_quarantine_health(coordinator)
            finally:
                coordinator.close()

            self._assert_persisted_quarantine_health(coordinator)

    def test_healthy_symbol_read_preserves_quarantine_diagnosis(self) -> None:
        with TemporaryDirectory() as temporary:
            coordinator, quarantine_sha256 = self._create_stream_quarantine(
                Path(temporary),
                run_id="quarantine-scope-run",
            )
            try:
                with self.assertRaises(SessionBarRevision) as caught:
                    coordinator.closed_bars(
                        "SPY",
                        session=SESSION,
                        as_of_utc=OPEN + timedelta(minutes=2, seconds=1),
                        run_id="quarantine-scope-run",
                    )
                self.assertEqual(
                    quarantine_sha256,
                    caught.exception.quarantine_sha256,
                )
                # A legitimate quarantine isolates only its symbol: the peer
                # read may proceed, but its health persistence must not erase
                # the original quarantine diagnosis.
                coordinator.closed_bars(
                    "QQQ",
                    session=SESSION,
                    as_of_utc=OPEN + timedelta(minutes=2, seconds=1),
                    run_id="quarantine-scope-run",
                )
                self._assert_persisted_quarantine_health(coordinator)
                health = coordinator.health()
                self.assertTrue(health.degraded)
                self.assertFalse(health.stream_ready)
                self.assertEqual(
                    "BAR_REVISION_SESSION_QUARANTINED",
                    health.degraded_reason,
                )
            finally:
                coordinator.close()

            self._assert_persisted_quarantine_health(coordinator)


if __name__ == "__main__":
    unittest.main()
