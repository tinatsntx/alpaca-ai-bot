"""Registered V1R2 day-strategy revision: exact values and gate behavior."""

from __future__ import annotations

from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from alpaca_bot.autonomous_canary import (
    AutonomousPaperCanary,
    CanaryError,
    FrozenV1CandidateAuthority,
)
from alpaca_bot.autonomous_session import (
    ScheduledPaperSessionEngine,
    SessionEngineError,
    SessionRecord,
    SessionStateStore,
    _new_session_strategy_config,
    _prior_session_recovery_strategy_config,
)
from alpaca_bot.data import Feed, MarketBar
from alpaca_bot.domain import OrderPurpose, OrderSide, TradeCandidate
from alpaca_bot.market_calendar import OfficialSessionCalendar, session_from_eastern
from alpaca_bot.replay import BASE, ReplayClock, ReplayEngine
from alpaca_bot.strategy import (
    REGISTERED_V1R2_STRATEGY_VERSION,
    OpeningRangeConfig,
    OpeningRangeMomentumStrategy,
    Regime,
    StrategyError,
    registered_v1r2_config,
)
from tests.test_replay_strategy import context, official_calendar, replay_events


UTC = timezone.utc


def _calendar() -> OfficialSessionCalendar:
    session = session_from_eastern(
        date(2026, 7, 21),
        calendar_version="test-calendar-v1",
        source="test-official-calendar",
    )
    return OfficialSessionCalendar(
        [session],
        covered_dates=[session.session_date],
        calendar_name="XNYS",
        calendar_version="test-calendar-v1",
        source="test-official-calendar",
    )


def _bar(
    index: int,
    start: datetime,
    *,
    close: Decimal,
    high: Decimal,
    volume: Decimal,
) -> MarketBar:
    return MarketBar(
        event_id=f"bar-{index:02d}",
        symbol="SPY",
        start_at=start,
        end_at=start + timedelta(minutes=1),
        available_at=start + timedelta(minutes=1),
        open=Decimal("100"),
        high=high,
        low=Decimal("99.98"),
        close=close,
        volume=volume,
        feed=Feed.IEX,
        sequence=index,
    )


def _range_bound_moderate_volume_bars(
    open_utc: datetime,
) -> tuple[MarketBar, ...]:
    bars: list[MarketBar] = []
    for index in range(30):
        bars.append(
            _bar(
                index,
                open_utc + timedelta(minutes=index),
                close=Decimal("100.05"),
                high=Decimal("100.10"),
                volume=Decimal("100"),
            )
        )
    post_range = (
        (Decimal("100.20"), Decimal("100.21"), Decimal("100")),
        (Decimal("100.21"), Decimal("100.22"), Decimal("100")),
        (Decimal("100.22"), Decimal("100.23"), Decimal("100")),
        (Decimal("100.22"), Decimal("100.23"), Decimal("100")),
        (Decimal("100.23"), Decimal("100.24"), Decimal("100")),
        (Decimal("100.24"), Decimal("100.25"), Decimal("115")),
    )
    for offset, (close, high, volume) in enumerate(post_range):
        bars.append(
            _bar(
                30 + offset,
                open_utc + timedelta(minutes=30 + offset),
                close=close,
                high=high,
                volume=volume,
            )
        )
    return tuple(bars)


class RegisteredV1R2ConfigTests(unittest.TestCase):
    def test_factory_returns_exact_registered_values(self) -> None:
        config = registered_v1r2_config(expected_feed=Feed.IEX)
        self.assertEqual("ORB_30M_EXPIRY_5M_V1", config.strategy_id)
        self.assertEqual(REGISTERED_V1R2_STRATEGY_VERSION, config.strategy_version)
        self.assertEqual(timedelta(minutes=30), config.opening_range)
        self.assertEqual(timedelta(minutes=5), config.signal_expiry)
        self.assertEqual(Decimal("1.10"), config.min_relative_volume)
        self.assertEqual((Regime.RISK_ON, Regime.RANGE_BOUND), config.allowed_regimes)
        self.assertEqual(Decimal("40"), config.stop_loss_bps)
        self.assertEqual(Decimal("80"), config.take_profit_bps)

    def test_registered_values_are_immutable_for_the_version_string(self) -> None:
        config = registered_v1r2_config(expected_feed=Feed.IEX)
        mutations = {
            "feed": {"expected_feed": Feed.SIP},
            "universe": {"universe": ("SPY",)},
            "opening_range": {"opening_range": timedelta(minutes=15)},
            "signal_expiry": {"signal_expiry": timedelta(minutes=4)},
            "bar_interval": {"bar_interval": timedelta(minutes=5)},
            "breakout": {"breakout_buffer_bps": Decimal("3")},
            "quote_age": {"max_quote_age": timedelta(seconds=6)},
            "feature_age": {"max_feature_age": timedelta(minutes=6)},
            "spread": {"max_spread_bps": Decimal("21")},
            "relative_volume": {"min_relative_volume": Decimal("1.05")},
            "regime": {"allowed_regimes": (Regime.RISK_ON,)},
            "stop": {"stop_loss_bps": Decimal("30")},
            "target": {"take_profit_bps": Decimal("90")},
            "holding": {"maximum_holding_period": timedelta(minutes=61)},
        }
        for name, changes in mutations.items():
            with self.subTest(parameter=name):
                with self.assertRaises(StrategyError):
                    replace(config, **changes)

    def test_candidate_authority_accepts_the_registered_revision(self) -> None:
        FrozenV1CandidateAuthority._require_frozen_config(
            registered_v1r2_config(expected_feed=Feed.IEX)
        )
        with self.assertRaises(CanaryError):
            FrozenV1CandidateAuthority._require_frozen_config(
                OpeningRangeConfig(
                    expected_feed=Feed.IEX,
                    strategy_version="UNKNOWN_UNREGISTERED_VERSION",
                )
            )

    def test_registered_version_keeps_the_v1_family_id(self) -> None:
        with self.assertRaisesRegex(StrategyError, "strategy family id"):
            OpeningRangeConfig(
                expected_feed=Feed.IEX,
                strategy_id="PRICE_ONLY_ORB_30M_EXPIRY_5M_BASELINE_V1",
                strategy_version=REGISTERED_V1R2_STRATEGY_VERSION,
                min_relative_volume=Decimal("1.10"),
                allowed_regimes=(Regime.RISK_ON, Regime.RANGE_BOUND),
            )

    def test_v1r2_admits_range_bound_moderate_volume_anchor(self) -> None:
        calendar = _calendar()
        session = calendar.session_for_timestamp(
            datetime(2026, 7, 21, 14, 0, tzinfo=UTC)
        )
        assert session is not None
        bars = _range_bound_moderate_volume_bars(session.open_utc)
        as_of = bars[-1].available_at + timedelta(seconds=1)

        revised = OpeningRangeMomentumStrategy(
            registered_v1r2_config(expected_feed=Feed.IEX), calendar
        )
        selection = revised.select_qualifying_signal(
            symbol="SPY", bars=bars, as_of_utc=as_of
        )
        self.assertEqual("qualifying_signal_selected", selection.reason_code)
        assert selection.signal is not None
        self.assertEqual(bars[-1].event_id, selection.signal.event_id)

        frozen = OpeningRangeMomentumStrategy(
            OpeningRangeConfig(expected_feed=Feed.IEX), calendar
        )
        frozen_selection = frozen.select_qualifying_signal(
            symbol="SPY", bars=bars, as_of_utc=as_of
        )
        self.assertIsNone(frozen_selection.signal)
        self.assertIn(
            frozen_selection.reason_code,
            ("relative_volume_too_low", "regime_blocked"),
        )

    def test_v1r2_still_rejects_low_volume(self) -> None:
        calendar = _calendar()
        session = calendar.session_for_timestamp(
            datetime(2026, 7, 21, 14, 0, tzinfo=UTC)
        )
        assert session is not None
        bars = list(_range_bound_moderate_volume_bars(session.open_utc))
        starved = tuple(
            replace(bar, volume=Decimal("100")) if index == len(bars) - 1 else bar
            for index, bar in enumerate(bars)
        )
        revised = OpeningRangeMomentumStrategy(
            registered_v1r2_config(expected_feed=Feed.IEX), calendar
        )
        selection = revised.select_qualifying_signal(
            symbol="SPY",
            bars=starved,
            as_of_utc=starved[-1].available_at + timedelta(seconds=1),
        )
        self.assertIsNone(selection.signal)
        self.assertEqual("relative_volume_too_low", selection.reason_code)

    def test_v1r2_exit_and_recovery_exit_inherit_entry_identity(self) -> None:
        entry = TradeCandidate(
            stable_id="candidate_entry_v1r2",
            strategy_id="ORB_30M_EXPIRY_5M_V1",
            strategy_version=REGISTERED_V1R2_STRATEGY_VERSION,
            symbol="SPY",
            side=OrderSide.BUY,
            observed_at_utc=datetime(2026, 7, 21, 14, 0, tzinfo=UTC),
            available_at_utc=datetime(2026, 7, 21, 14, 0, 1, tzinfo=UTC),
            run_id="autocanary_v1r2_identity",
            correlation_id="session_20260721",
            model_id="CONTEXT_GATED_ORB_FROZEN_V1",
        )
        observed = datetime(2026, 7, 21, 14, 30, tzinfo=UTC)

        normal = AutonomousPaperCanary._build_exit_candidate(
            object(), entry, observed, Decimal("0.25"), "FIXED_STOP_EXIT"
        )
        recovery = AutonomousPaperCanary._build_recovery_exit_candidate(
            object(),
            entry,
            observed,
            Decimal("0.25"),
            ("intent_prior_exit",),
        )

        for candidate in (normal, recovery):
            self.assertEqual(entry.strategy_id, candidate.strategy_id)
            self.assertEqual(entry.strategy_version, candidate.strategy_version)
            self.assertIs(OrderPurpose.EXIT, candidate.purpose)
            self.assertIs(OrderSide.SELL, candidate.side)

    def test_new_sessions_use_v1r2_but_historical_recovery_keeps_v1(self) -> None:
        self.assertEqual(
            REGISTERED_V1R2_STRATEGY_VERSION,
            _new_session_strategy_config().strategy_version,
        )
        self.assertEqual(
            "FROZEN_V1",
            _prior_session_recovery_strategy_config().strategy_version,
        )
        self.assertEqual(
            REGISTERED_V1R2_STRATEGY_VERSION,
            _prior_session_recovery_strategy_config(
                REGISTERED_V1R2_STRATEGY_VERSION
            ).strategy_version,
        )

    def test_session_store_preserves_exact_v1r2_restart_lineage(self) -> None:
        calendar = _calendar()
        session = calendar.session_on(date(2026, 7, 21))
        assert session is not None
        specification_sha256 = "a" * 64
        manifest_byte_sha256 = "b" * 64
        with TemporaryDirectory() as temporary:
            database = Path(temporary) / "session.sqlite3"
            store = SessionStateStore(database)
            created = store.ensure(
                session,
                calendar.checksum,
                strategy_version=REGISTERED_V1R2_STRATEGY_VERSION,
                strategy_specification_sha256=specification_sha256,
                strategy_manifest_byte_sha256=manifest_byte_sha256,
            )
            restarted = SessionStateStore(database).get(session.session_date)

        self.assertIsNotNone(restarted)
        assert restarted is not None
        self.assertEqual(created.run_id, restarted.run_id)
        self.assertEqual(
            REGISTERED_V1R2_STRATEGY_VERSION,
            restarted.strategy_version,
        )
        self.assertEqual(
            specification_sha256,
            restarted.strategy_specification_sha256,
        )
        self.assertEqual(
            manifest_byte_sha256,
            restarted.strategy_manifest_byte_sha256,
        )

    def test_restart_resolves_legacy_v1_and_v1r2_from_durable_lineage(
        self,
    ) -> None:
        active_specification = "a" * 64
        active_manifest = "b" * 64
        recovery_specification = "c" * 64
        recovery_manifest = "d" * 64
        engine = object.__new__(ScheduledPaperSessionEngine)
        engine.specification_sha256 = active_specification
        engine.manifest_byte_sha256 = active_manifest
        engine.recovery_specification_sha256 = recovery_specification
        engine.recovery_manifest_byte_sha256 = recovery_manifest
        common = {
            "session_date": "2026-07-21",
            "run_id": "autocanary_20260721_lineage",
            "open_utc": datetime(2026, 7, 21, 13, 30, tzinfo=UTC),
            "close_utc": datetime(2026, 7, 21, 20, 0, tzinfo=UTC),
            "calendar_sha256": "e" * 64,
            "state": "RECOVERY_DUE",
            "next_run_at_utc": datetime(2026, 7, 21, 20, 1, tzinfo=UTC),
        }

        legacy = SessionRecord(**common)
        legacy_config, legacy_specification, legacy_manifest = (
            engine._strategy_lineage(legacy)
        )
        self.assertEqual("FROZEN_V1", legacy_config.strategy_version)
        self.assertEqual(recovery_specification, legacy_specification)
        self.assertEqual(recovery_manifest, legacy_manifest)

        revised = SessionRecord(
            **common,
            strategy_version=REGISTERED_V1R2_STRATEGY_VERSION,
            strategy_specification_sha256=active_specification,
            strategy_manifest_byte_sha256=active_manifest,
        )
        revised_config, revised_specification, revised_manifest = (
            engine._strategy_lineage(revised)
        )
        self.assertEqual(
            REGISTERED_V1R2_STRATEGY_VERSION,
            revised_config.strategy_version,
        )
        self.assertEqual(active_specification, revised_specification)
        self.assertEqual(active_manifest, revised_manifest)

        with self.assertRaisesRegex(
            SessionEngineError,
            "lineage differs",
        ):
            engine._strategy_lineage(
                replace(
                    revised,
                    strategy_specification_sha256="f" * 64,
                )
            )

    def test_v1r2_replay_is_deterministic(self) -> None:
        events = replay_events()

        def run() -> object:
            return ReplayEngine(
                strategy=OpeningRangeMomentumStrategy(
                    registered_v1r2_config(expected_feed=Feed.IEX),
                    official_calendar(),
                ),
                expected_feed=Feed.IEX,
                scenario=BASE,
                clock=ReplayClock(events[0].available_at),
            ).run(events, context=context(), seed=29)

        first = run()
        second = run()
        self.assertEqual(first, second)
        self.assertEqual(first.result_hash, second.result_hash)
        self.assertEqual(
            REGISTERED_V1R2_STRATEGY_VERSION,
            first.candidates[0].strategy_version,
        )


if __name__ == "__main__":
    unittest.main()
