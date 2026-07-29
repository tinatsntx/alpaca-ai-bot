from __future__ import annotations

from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
import unittest

from alpaca_bot.bar_gap_policy import (
    BAR_GAP_FILL_CONTRACT,
    BAR_ORIGIN_IMPUTED,
)
from alpaca_bot.data import DataGapError, Feed, MarketBar
from alpaca_bot.live_bar_gap_normalization import (
    ImputedLiveMarketBar,
    bar_is_imputed,
    normalize_live_closed_bars,
)
from alpaca_bot.market_calendar import (
    OfficialSessionCalendar,
    session_from_eastern,
)
from alpaca_bot.strategy import (
    OpeningRangeMomentumStrategy,
    derive_causal_features,
    registered_v1r2_config,
)
from alpaca_bot.strategy_v2_candidate import derive_causal_atr


UTC = timezone.utc
SESSION = session_from_eastern(
    date(2026, 7, 21),
    calendar_version="live-gap-test-v1",
    source="unit_test",
)
CALENDAR = OfficialSessionCalendar(
    (SESSION,),
    covered_dates=(SESSION.session_date,),
    calendar_name=SESSION.calendar_name,
    calendar_version=SESSION.calendar_version,
    source=SESSION.source,
)


def observed_bar(
    index: int,
    *,
    feed: Feed = Feed.IEX,
    close: Decimal = Decimal("100"),
    high: Decimal = Decimal("100.10"),
    volume: Decimal = Decimal("100"),
) -> MarketBar:
    start = SESSION.open_utc + timedelta(minutes=index)
    return MarketBar(
        event_id=f"{feed.value}-observed-{index:03d}",
        symbol="SPY",
        start_at=start,
        end_at=start + timedelta(minutes=1),
        available_at=start + timedelta(minutes=1),
        open=Decimal("100"),
        high=max(high, close),
        low=Decimal("99.90"),
        close=close,
        volume=volume,
        feed=feed,
        sequence=index,
    )


def normalize(
    bars: tuple[MarketBar, ...],
    *,
    as_of_utc: datetime,
    feed: Feed = Feed.IEX,
):
    return normalize_live_closed_bars(
        bars,
        symbol="SPY",
        session=SESSION,
        as_of_utc=as_of_utc,
        expected_feed=feed,
    )


def imputed_from(bar: MarketBar, *, price: Decimal | None = None) -> MarketBar:
    value = price if price is not None else bar.close
    prior_sha256 = "a" * 64
    root_sha256 = "b" * 64
    return ImputedLiveMarketBar(
        event_id=f"imputed-{bar.sequence}",
        symbol=bar.symbol,
        start_at=bar.start_at,
        end_at=bar.end_at,
        available_at=bar.end_at + timedelta(seconds=60),
        open=value,
        high=value,
        low=value,
        close=value,
        volume=Decimal("0"),
        feed=bar.feed,
        sequence=bar.sequence,
        immediate_prior_record_sha256=prior_sha256,
        root_observed_record_sha256=root_sha256,
        absence_confirmation_at_utc=bar.end_at + timedelta(seconds=60),
    )


class LiveBarGapNormalizationTests(unittest.TestCase):
    def test_single_iex_gap_is_causal_prior_close_with_exact_ancestry(self) -> None:
        source = (observed_bar(0), observed_bar(2), observed_bar(3))
        batch = normalize(
            source,
            as_of_utc=SESSION.open_utc + timedelta(minutes=5),
        )

        self.assertEqual(4, len(batch.bars))
        derived = batch.bars[1]
        self.assertTrue(bar_is_imputed(derived))
        self.assertEqual(BAR_ORIGIN_IMPUTED, derived.bar_origin)
        self.assertEqual(BAR_GAP_FILL_CONTRACT, derived.derivation_contract)
        self.assertEqual(source[0].close, derived.open)
        self.assertEqual(source[0].close, derived.high)
        self.assertEqual(source[0].close, derived.low)
        self.assertEqual(source[0].close, derived.close)
        self.assertEqual(Decimal("0"), derived.volume)
        self.assertEqual(source[0].checksum, derived.immediate_prior_record_sha256)
        self.assertEqual(source[0].checksum, derived.root_observed_record_sha256)
        self.assertEqual(
            derived.end_at + timedelta(seconds=60),
            derived.available_at,
        )
        self.assertEqual(3, batch.evidence.observed_bar_count)
        self.assertEqual(1, batch.evidence.imputed_bar_count)
        self.assertEqual(Feed.IEX, batch.evidence.feed)

    def test_opening_minute_and_fixed_absence_bounds_fail_closed(self) -> None:
        with self.assertRaisesRegex(DataGapError, "first official-session"):
            normalize(
                tuple(observed_bar(index) for index in range(1, 5)),
                as_of_utc=SESSION.open_utc + timedelta(minutes=6),
            )

        consecutive_gap = tuple(
            observed_bar(index) for index in (0, *range(12, 20))
        )
        with self.assertRaisesRegex(DataGapError, "consecutive bound"):
            normalize(
                consecutive_gap,
                as_of_utc=SESSION.open_utc + timedelta(minutes=21),
            )

        total_gap_indices = set(range(1, 243, 2))
        total_gap = tuple(
            observed_bar(index)
            for index in range(390)
            if index not in total_gap_indices
        )
        with self.assertRaisesRegex(DataGapError, "total bound"):
            normalize(
                total_gap,
                as_of_utc=SESSION.close_utc + timedelta(minutes=1),
            )

        fraction_gap_indices = set(range(3, 100, 3))
        fraction_gap = tuple(
            observed_bar(index)
            for index in range(100)
            if index not in fraction_gap_indices
        )
        with self.assertRaisesRegex(DataGapError, "fraction bound"):
            normalize(
                fraction_gap,
                as_of_utc=SESSION.open_utc + timedelta(minutes=101),
            )

    def test_sip_never_activates_imputation(self) -> None:
        complete = tuple(observed_bar(index, feed=Feed.SIP) for index in range(3))
        batch = normalize(
            complete,
            as_of_utc=SESSION.open_utc + timedelta(minutes=4),
            feed=Feed.SIP,
        )
        self.assertEqual(complete, batch.bars)
        self.assertEqual(0, batch.evidence.imputed_bar_count)
        self.assertEqual(Feed.SIP, batch.evidence.feed)

        with self.assertRaisesRegex(DataGapError, "non-IEX"):
            normalize(
                (complete[0], complete[2]),
                as_of_utc=SESSION.open_utc + timedelta(minutes=4),
                feed=Feed.SIP,
            )

    def test_imputed_opening_candidate_and_feature_inputs_cannot_trade(self) -> None:
        strategy = OpeningRangeMomentumStrategy(
            registered_v1r2_config(expected_feed=Feed.IEX),
            CALENDAR,
        )
        opening_source = tuple(
            observed_bar(index)
            for index in range(36)
            if index != 10
        )
        opening_batch = normalize(
            opening_source,
            as_of_utc=SESSION.open_utc + timedelta(minutes=37),
        )
        opening_selection = strategy.select_qualifying_signal(
            symbol="SPY",
            bars=opening_batch.bars,
            as_of_utc=SESSION.open_utc + timedelta(minutes=37),
        )
        self.assertIsNone(opening_selection.signal)
        self.assertEqual(
            "opening_range_imputed_no_trade",
            opening_selection.reason_code,
        )

        opening_bars = tuple(observed_bar(index) for index in range(30))
        imputed_breakout = imputed_from(
            observed_bar(
                30,
                close=Decimal("100.50"),
                high=Decimal("100.50"),
            ),
            price=Decimal("100.50"),
        )
        price_only = OpeningRangeMomentumStrategy(
            registered_v1r2_config(expected_feed=Feed.IEX),
            CALENDAR,
            use_context_gates=False,
        )
        candidate_selection = price_only.select_qualifying_signal(
            symbol="SPY",
            bars=(*opening_bars, imputed_breakout),
            as_of_utc=imputed_breakout.available_at,
        )
        self.assertIsNone(candidate_selection.signal)
        self.assertEqual(
            "imputed_candidate_anchor_no_trade",
            candidate_selection.reason_code,
        )

        feature_bars = [
            observed_bar(index)
            for index in range(36)
        ]
        for index in range(30, 35):
            feature_bars[index] = replace(
                feature_bars[index],
                close=Decimal("100.20"),
                high=Decimal("100.21"),
            )
        feature_bars[32] = imputed_from(feature_bars[32])
        feature_bars[35] = replace(
            feature_bars[35],
            close=Decimal("100.24"),
            high=Decimal("100.25"),
            volume=Decimal("115"),
        )
        feature_selection = strategy.select_qualifying_signal(
            symbol="SPY",
            bars=tuple(feature_bars),
            as_of_utc=SESSION.open_utc + timedelta(minutes=37),
        )
        self.assertIsNone(feature_selection.signal)
        self.assertEqual(
            "imputed_feature_window_no_trade",
            feature_selection.reason_code,
        )

    def test_direct_rvol_regime_and_atr_derivation_reject_imputed_windows(self) -> None:
        bars = [observed_bar(index) for index in range(15)]
        bars[10] = imputed_from(bars[10])
        feature_snapshot = derive_causal_features(
            bars[9:15],
            as_of_utc=SESSION.open_utc + timedelta(minutes=17),
        )
        self.assertIsNone(feature_snapshot.relative_volume)
        self.assertIsNone(feature_snapshot.regime)
        self.assertIn(
            "relative_volume_imputed_dependency",
            feature_snapshot.reason_codes,
        )
        self.assertIn("regime_imputed_dependency", feature_snapshot.reason_codes)
        self.assertIsNone(
            derive_causal_atr(
                bars,
                anchor_event_id=bars[-1].event_id,
            )
        )


if __name__ == "__main__":
    unittest.main()
