from __future__ import annotations

import unittest
from dataclasses import replace
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal

from alpaca_bot.data import FeedIntegrityError, canonical_sha256
from alpaca_bot.dataset import (
    CorporateAction,
    DatasetError,
    DatasetManifest,
    LabelWindow,
    PurgeEmbargoPolicy,
)
from alpaca_bot.market_calendar import (
    CalendarUnavailable,
    MarketClosed,
    OfficialSessionCalendar,
    session_from_eastern,
)


UTC = timezone.utc
DAY = date(2026, 7, 3)
HASHES = tuple(canonical_sha256({"event": index}) for index in range(4))


def calendar() -> OfficialSessionCalendar:
    early = session_from_eastern(
        DAY,
        close_time=time(13, 0),
        calendar_version="cal_2026_07",
        source="official_test_fixture",
        is_early_close=True,
    )
    return OfficialSessionCalendar(
        (early,),
        covered_dates=(DAY, date(2026, 7, 4)),
        calendar_name="XNYS",
        calendar_version="cal_2026_07",
        source="official_test_fixture",
    )


def manifest(**overrides: object) -> DatasetManifest:
    cal = calendar()
    start = datetime(2026, 7, 1, tzinfo=UTC)
    end = datetime(2026, 7, 3, 18, tzinfo=UTC)
    action = CorporateAction(
        action_id="split_AAPL_2026",
        symbol="AAPL",
        action_type="split",
        effective_at_utc=datetime(2026, 7, 2, 13, 30, tzinfo=UTC),
        available_at_utc=datetime(2026, 7, 1, 20, tzinfo=UTC),
        source="official_actions",
        source_checksum=HASHES[3],
        split_factor=Decimal("2"),
    )
    values: dict[str, object] = {
        "feed": "iex",
        "source": "alpaca_historical_fixture",
        "as_of_utc": datetime(2026, 7, 3, 20, tzinfo=UTC),
        "created_at_utc": datetime(2026, 7, 3, 20, 1, tzinfo=UTC),
        "window_start_utc": start,
        "window_end_utc": end,
        "calendar_name": "XNYS",
        "calendar_version": "cal_2026_07",
        "calendar_hash": cal.checksum,
        "raw_event_hashes": HASHES[:3],
        "normalization_version": "norm_4",
        "feature_version": "features_4",
        "label_version": "labels_4",
        "sentiment_version": "sentiment_4",
        "corporate_actions": (action,),
        "corporate_action_policy": "point_in_time_v1",
        "universe_hash": HASHES[0],
        "missing_data_hash": HASHES[1],
        "correction_log_hash": HASHES[2],
        "code_hash": HASHES[3],
        "dependency_hash": canonical_sha256("deps"),
        "purge_before": timedelta(minutes=30),
        "embargo_after": timedelta(minutes=30),
    }
    values.update(overrides)
    return DatasetManifest(**values)


class OfficialCalendarTests(unittest.TestCase):
    def test_early_close_and_cutoff_use_injected_official_close(self) -> None:
        cal = calendar()
        session = cal.require_session(DAY)
        self.assertTrue(session.is_early_close)
        self.assertEqual(session.close_utc.hour, 17)  # 13:00 New York in July
        self.assertEqual(
            cal.entry_cutoff(session, 30),
            datetime(2026, 7, 3, 16, 30, tzinfo=UTC),
        )
        cal.require_before_entry_cutoff(
            datetime(2026, 7, 3, 16, 29, 59, tzinfo=UTC),
            minutes_before_close=30,
        )
        with self.assertRaises(MarketClosed):
            cal.require_before_entry_cutoff(
                datetime(2026, 7, 3, 16, 30, tzinfo=UTC),
                minutes_before_close=30,
            )

    def test_known_closure_and_missing_coverage_are_distinct_failures(self) -> None:
        cal = calendar()
        self.assertIsNone(cal.session_on(date(2026, 7, 4)))
        with self.assertRaises(MarketClosed):
            cal.require_session(date(2026, 7, 4))
        with self.assertRaises(CalendarUnavailable):
            cal.session_on(date(2026, 7, 5))

    def test_calendar_hash_is_input_order_independent(self) -> None:
        first = calendar()
        session = first.require_session(DAY)
        second = OfficialSessionCalendar(
            (session,),
            covered_dates=(date(2026, 7, 4), DAY),
            calendar_name="XNYS",
            calendar_version="cal_2026_07",
            source="official_test_fixture",
        )
        self.assertEqual(first.checksum, second.checksum)


class DatasetManifestTests(unittest.TestCase):
    def test_manifest_hash_is_stable_under_set_like_input_reordering(self) -> None:
        first = manifest(raw_event_hashes=HASHES[:3])
        second = manifest(raw_event_hashes=tuple(reversed(HASHES[:3])))
        self.assertEqual(first.manifest_hash, second.manifest_hash)
        self.assertEqual(first.data_snapshot_id, second.data_snapshot_id)

    def test_any_provenance_change_changes_snapshot(self) -> None:
        base = manifest()
        variants = (
            replace(base, feature_version="features_5"),
            replace(base, raw_event_hashes=(HASHES[0], HASHES[1], HASHES[3])),
            replace(base, embargo_after=timedelta(minutes=31)),
        )
        for changed in variants:
            self.assertNotEqual(base.manifest_hash, changed.manifest_hash)

    def test_mixed_or_delayed_feed_is_rejected(self) -> None:
        with self.assertRaises(FeedIntegrityError):
            manifest(feed="delayed_sip")
        snapshot = manifest()
        with self.assertRaises(DatasetError):
            snapshot.require_event_feed(("iex", "sip"))

    def test_future_known_corporate_action_is_not_backfilled(self) -> None:
        future = replace(
            manifest().corporate_actions[0],
            available_at_utc=datetime(2026, 7, 4, tzinfo=UTC),
        )
        with self.assertRaises(DatasetError):
            manifest(corporate_actions=(future,))

    def test_corporate_action_source_checksum_must_be_full_sha256(self) -> None:
        with self.assertRaises(DatasetError):
            CorporateAction(
                action_id="bad_action", symbol="AAPL", action_type="split",
                effective_at_utc=datetime(2026, 7, 2, tzinfo=UTC),
                available_at_utc=datetime(2026, 7, 1, tzinfo=UTC),
                source="fixture", source_checksum="short", split_factor=Decimal("2"),
            )

    def test_purge_embargo_boundaries_are_deterministic(self) -> None:
        base = datetime(2026, 7, 20, 14, tzinfo=UTC)
        holdout = LabelWindow("validation", base, base, base + timedelta(hours=1))
        before = LabelWindow(
            "safe_before", base - timedelta(hours=2),
            base - timedelta(hours=2), base - timedelta(hours=1, minutes=1),
        )
        purged = LabelWindow(
            "purged", base - timedelta(minutes=15),
            base - timedelta(minutes=15), base - timedelta(minutes=5),
        )
        embargoed = LabelWindow(
            "embargoed", base + timedelta(hours=1, minutes=15),
            base + timedelta(hours=1, minutes=15), base + timedelta(hours=1, minutes=20),
        )
        after = LabelWindow(
            "safe_after", base + timedelta(hours=2),
            base + timedelta(hours=2), base + timedelta(hours=2, minutes=5),
        )
        policy = PurgeEmbargoPolicy(timedelta(minutes=30), timedelta(minutes=30))
        kept = policy.filter_training((before, purged, embargoed, after), (holdout,))
        self.assertEqual(tuple(item.example_id for item in kept), ("safe_before", "safe_after"))


if __name__ == "__main__":
    unittest.main()
