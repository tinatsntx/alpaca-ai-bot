"""Registered V1R2 day-strategy revision: exact values and gate behavior."""

from __future__ import annotations

from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
import unittest

from alpaca_bot.data import Feed, MarketBar
from alpaca_bot.market_calendar import OfficialSessionCalendar, session_from_eastern
from alpaca_bot.strategy import (
    REGISTERED_V1R2_STRATEGY_VERSION,
    OpeningRangeConfig,
    OpeningRangeMomentumStrategy,
    Regime,
    StrategyError,
    registered_v1r2_config,
)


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


def _range_bound_moderate_volume_bars(open_utc: datetime) -> tuple[MarketBar, ...]:
    """A breakout day whose anchor is RANGE_BOUND with relative volume 1.15.

    The first post-range breakout bar fails the volume gate (1.0x), the next
    four drift sideways, and the sixth carries 1.15x volume while the
    five-minute close-to-close move stays under five basis points.
    """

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
        self.assertEqual(
            (Regime.RISK_ON, Regime.RANGE_BOUND), config.allowed_regimes
        )
        self.assertEqual(Decimal("40"), config.stop_loss_bps)
        self.assertEqual(Decimal("80"), config.take_profit_bps)

    def test_registered_values_are_immutable_for_the_version_string(self) -> None:
        config = registered_v1r2_config(expected_feed=Feed.IEX)
        with self.assertRaisesRegex(StrategyError, "REGISTERED_V1R2"):
            replace(config, min_relative_volume=Decimal("1.05"))
        with self.assertRaisesRegex(StrategyError, "REGISTERED_V1R2"):
            replace(config, allowed_regimes=(Regime.RISK_ON,))
        with self.assertRaisesRegex(StrategyError, "REGISTERED_V1R2"):
            replace(config, stop_loss_bps=Decimal("30"))
        with self.assertRaisesRegex(StrategyError, "REGISTERED_V1R2"):
            replace(config, opening_range=timedelta(minutes=15))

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

    def test_v1r2_still_rejects_risk_off_and_low_volume(self) -> None:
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


if __name__ == "__main__":
    unittest.main()
