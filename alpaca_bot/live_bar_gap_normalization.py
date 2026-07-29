"""Bounded causal omitted-bar normalization for the live IEX paper scan.

The derived bars in this module exist only to preserve a complete minute grid.
They are provenance-marked and must never anchor a candidate, enter a feature
window, or supply an execution or outcome price.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Iterable

from .bar_gap_policy import (
    BAR_ABSENCE_CONFIRMATION_DELAY_SECONDS,
    BAR_GAP_FILL_CONTRACT,
    BAR_ORIGIN_IMPUTED,
    BAR_ORIGIN_OBSERVED,
    MAX_CONSECUTIVE_IMPUTED_BARS,
    MAX_IMPUTED_FRACTION_BPS,
    MAX_TOTAL_IMPUTED_BARS,
)
from .data import (
    DataGapError,
    DataIntegrityError,
    Feed,
    FeedIntegrityError,
    MarketBar,
    canonical_sha256,
    require_feed,
    require_utc,
)
from .market_calendar import MarketSession


class LiveBarGapError(DataGapError):
    """Safe per-symbol failure with bounded count evidence."""

    def __init__(
        self,
        message: str,
        *,
        feed: Feed,
        observed_bar_count: int,
        missing_bar_count: int,
        expected_bar_count: int,
        maximum_consecutive_missing_bars: int,
        missing_fraction_bps: int,
    ) -> None:
        super().__init__(message)
        self.feed = require_feed(feed)
        self.observed_bar_count = observed_bar_count
        self.missing_bar_count = missing_bar_count
        self.expected_bar_count = expected_bar_count
        self.maximum_consecutive_missing_bars = maximum_consecutive_missing_bars
        self.missing_fraction_bps = missing_fraction_bps
        for name in (
            "observed_bar_count",
            "missing_bar_count",
            "expected_bar_count",
            "maximum_consecutive_missing_bars",
            "missing_fraction_bps",
        ):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, int) or value < 0:
                raise ValueError(f"{name} must be a nonnegative integer")
        if observed_bar_count + missing_bar_count != expected_bar_count:
            raise ValueError("live gap failure counts are inconsistent")

    def copy_without_traceback(self) -> LiveBarGapError:
        return LiveBarGapError(
            str(self),
            feed=self.feed,
            observed_bar_count=self.observed_bar_count,
            missing_bar_count=self.missing_bar_count,
            expected_bar_count=self.expected_bar_count,
            maximum_consecutive_missing_bars=(
                self.maximum_consecutive_missing_bars
            ),
            missing_fraction_bps=self.missing_fraction_bps,
        )


@dataclass(frozen=True, slots=True)
class ImputedLiveMarketBar(MarketBar):
    """Prior-close continuity record with exact causal ancestry."""

    bar_origin: str = BAR_ORIGIN_IMPUTED
    derivation_contract: str = BAR_GAP_FILL_CONTRACT
    immediate_prior_record_sha256: str = ""
    root_observed_record_sha256: str = ""
    absence_confirmation_at_utc: datetime | None = None

    def __post_init__(self) -> None:
        super(ImputedLiveMarketBar, self).__post_init__()
        if self.bar_origin != BAR_ORIGIN_IMPUTED:
            raise ValueError("live imputed bar origin is invalid")
        if self.derivation_contract != BAR_GAP_FILL_CONTRACT:
            raise ValueError("live imputed bar derivation contract is invalid")
        for name in (
            "immediate_prior_record_sha256",
            "root_observed_record_sha256",
        ):
            value = getattr(self, name)
            if (
                not isinstance(value, str)
                or len(value) != 64
                or any(character not in "0123456789abcdef" for character in value)
            ):
                raise ValueError(f"{name} must be lowercase SHA-256")
        confirmation = self.absence_confirmation_at_utc
        if confirmation is None:
            raise ValueError("live imputed bar requires absence confirmation")
        confirmation = require_utc(confirmation, "absence_confirmation_at_utc")
        object.__setattr__(self, "absence_confirmation_at_utc", confirmation)
        expected = self.end_at + timedelta(
            seconds=BAR_ABSENCE_CONFIRMATION_DELAY_SECONDS
        )
        if confirmation != expected or self.available_at != expected:
            raise ValueError("live imputed bar availability is not causally confirmed")
        if (
            self.open != self.high
            or self.open != self.low
            or self.open != self.close
            or self.volume != 0
        ):
            raise ValueError("live imputed bar must be prior-close OHLC with zero volume")


@dataclass(frozen=True, slots=True)
class LiveBarBatchEvidence:
    """Bounded provenance summary persisted with every scan batch."""

    feed: Feed
    observed_bar_count: int
    imputed_bar_count: int
    normalized_bar_count: int
    maximum_consecutive_imputed_bars: int
    observed_imputed_fraction_bps: int
    imputed_event_ids: tuple[str, ...]
    contract: str = BAR_GAP_FILL_CONTRACT

    def __post_init__(self) -> None:
        object.__setattr__(self, "feed", require_feed(self.feed))
        if self.contract != BAR_GAP_FILL_CONTRACT:
            raise ValueError("live bar evidence contract is invalid")
        for name in (
            "observed_bar_count",
            "imputed_bar_count",
            "normalized_bar_count",
            "maximum_consecutive_imputed_bars",
            "observed_imputed_fraction_bps",
        ):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, int) or value < 0:
                raise ValueError(f"{name} must be a nonnegative integer")
        event_ids = tuple(self.imputed_event_ids)
        if len(event_ids) != len(set(event_ids)):
            raise ValueError("imputed event ids contain duplicates")
        object.__setattr__(self, "imputed_event_ids", event_ids)
        if (
            self.observed_bar_count + self.imputed_bar_count
            != self.normalized_bar_count
            or self.imputed_bar_count != len(event_ids)
            or self.imputed_bar_count > MAX_TOTAL_IMPUTED_BARS
            or self.maximum_consecutive_imputed_bars
            > MAX_CONSECUTIVE_IMPUTED_BARS
            or self.observed_imputed_fraction_bps > MAX_IMPUTED_FRACTION_BPS
        ):
            raise ValueError("live bar evidence exceeds the fixed policy")


@dataclass(frozen=True, slots=True)
class NormalizedLiveBarBatch:
    bars: tuple[MarketBar, ...]
    evidence: LiveBarBatchEvidence


def bar_origin(bar: MarketBar) -> str:
    origin = getattr(bar, "bar_origin", BAR_ORIGIN_OBSERVED)
    if origin not in {BAR_ORIGIN_OBSERVED, BAR_ORIGIN_IMPUTED}:
        raise DataIntegrityError("bar origin is invalid")
    return origin


def bar_is_imputed(bar: MarketBar) -> bool:
    return bar_origin(bar) == BAR_ORIGIN_IMPUTED


def summarize_live_bar_batch(bars: Iterable[MarketBar]) -> LiveBarBatchEvidence:
    ordered = tuple(bars)
    feeds = {bar.feed for bar in ordered}
    if len(feeds) > 1:
        raise FeedIntegrityError("live normalized bar batch mixes feeds")
    feed = next(iter(feeds), Feed.IEX)
    imputed_event_ids: list[str] = []
    consecutive = 0
    maximum_consecutive = 0
    for bar in ordered:
        if bar_is_imputed(bar):
            imputed_event_ids.append(bar.event_id)
            consecutive += 1
            maximum_consecutive = max(maximum_consecutive, consecutive)
        else:
            consecutive = 0
    imputed_count = len(imputed_event_ids)
    normalized_count = len(ordered)
    fraction_bps = (
        0 if normalized_count == 0 else imputed_count * 10_000 // normalized_count
    )
    return LiveBarBatchEvidence(
        feed=feed,
        observed_bar_count=normalized_count - imputed_count,
        imputed_bar_count=imputed_count,
        normalized_bar_count=normalized_count,
        maximum_consecutive_imputed_bars=maximum_consecutive,
        observed_imputed_fraction_bps=fraction_bps,
        imputed_event_ids=tuple(imputed_event_ids),
    )


def normalize_live_closed_bars(
    bars: Iterable[MarketBar],
    *,
    symbol: str,
    session: MarketSession,
    as_of_utc: datetime,
    expected_feed: Feed | str,
) -> NormalizedLiveBarBatch:
    """Complete the causally confirmed IEX minute grid within frozen bounds."""

    as_of = require_utc(as_of_utc, "live bar normalization as_of")
    selected_feed = require_feed(expected_feed)
    normalized_symbol = str(symbol).strip().upper()
    if not normalized_symbol:
        raise ValueError("live bar normalization symbol cannot be blank")
    ordered = tuple(sorted(bars, key=lambda bar: (bar.start_at, bar.event_id)))
    seen_event_ids: set[str] = set()
    by_start: dict[datetime, MarketBar] = {}
    for bar in ordered:
        if bar.event_id in seen_event_ids or bar.start_at in by_start:
            raise DataIntegrityError("live bar batch contains duplicates")
        seen_event_ids.add(bar.event_id)
        if bar.symbol != normalized_symbol:
            raise DataIntegrityError("live bar batch symbol differs")
        if bar.feed is not selected_feed:
            raise FeedIntegrityError("live bar batch feed differs")
        if bar.end_at - bar.start_at != timedelta(minutes=1):
            raise DataIntegrityError("live bar batch interval is not one minute")
        if not (
            session.open_utc
            <= bar.start_at
            < bar.end_at
            <= session.close_utc
        ):
            raise DataIntegrityError("live bar is outside the official session")
        if bar.available_at > as_of:
            raise DataIntegrityError("live bar is unavailable at normalization time")
        by_start[bar.start_at] = bar

    confirmation_boundary = (
        as_of - timedelta(seconds=BAR_ABSENCE_CONFIRMATION_DELAY_SECONDS)
    ).replace(second=0, microsecond=0)
    confirmation_boundary = min(max(confirmation_boundary, session.open_utc), session.close_utc)
    last_observed_end = max((bar.end_at for bar in ordered), default=session.open_utc)
    target_end = min(max(last_observed_end, confirmation_boundary), session.close_utc)
    if target_end <= session.open_utc:
        return NormalizedLiveBarBatch(ordered, summarize_live_bar_batch(ordered))

    expected_count = int((target_end - session.open_utc) / timedelta(minutes=1))
    expected_starts = tuple(
        session.open_utc + timedelta(minutes=index)
        for index in range(expected_count)
    )
    missing_starts = tuple(
        expected_start
        for expected_start in expected_starts
        if expected_start not in by_start
    )
    maximum_consecutive_missing = 0
    consecutive_missing = 0
    for expected_start in expected_starts:
        if expected_start in by_start:
            consecutive_missing = 0
        else:
            consecutive_missing += 1
            maximum_consecutive_missing = max(
                maximum_consecutive_missing,
                consecutive_missing,
            )
    missing_count = len(missing_starts)
    missing_fraction_bps = (
        0 if expected_count == 0 else missing_count * 10_000 // expected_count
    )

    def gap_error(message: str) -> LiveBarGapError:
        return LiveBarGapError(
            message,
            feed=selected_feed,
            observed_bar_count=expected_count - missing_count,
            missing_bar_count=missing_count,
            expected_bar_count=expected_count,
            maximum_consecutive_missing_bars=maximum_consecutive_missing,
            missing_fraction_bps=missing_fraction_bps,
        )

    if session.open_utc not in by_start:
        raise gap_error("the first official-session bar is absent")
    if selected_feed is not Feed.IEX and missing_starts:
        raise gap_error("non-IEX live feed gap cannot be imputed")
    if missing_count > MAX_TOTAL_IMPUTED_BARS:
        raise gap_error("live bar absences exceed the fixed total bound")
    if maximum_consecutive_missing > MAX_CONSECUTIVE_IMPUTED_BARS:
        raise gap_error("live bar absences exceed the fixed consecutive bound")
    if missing_fraction_bps > MAX_IMPUTED_FRACTION_BPS:
        raise gap_error("live bar absences exceed the fixed session fraction bound")

    completed: list[MarketBar] = []
    imputed_count = 0
    consecutive_imputed = 0
    prior_bar: MarketBar | None = None
    prior_record_sha256: str | None = None
    root_observed_record_sha256: str | None = None
    for index in range(expected_count):
        expected_start = session.open_utc + timedelta(minutes=index)
        current = by_start.get(expected_start)
        if current is not None:
            consecutive_imputed = 0
            prior_record_sha256 = current.checksum
            root_observed_record_sha256 = current.checksum
            completed.append(current)
            prior_bar = current
            continue
        if (
            prior_bar is None
            or prior_record_sha256 is None
            or root_observed_record_sha256 is None
        ):
            raise gap_error("live bar gap has no causal prior observation")
        confirmation_at = expected_start + timedelta(
            minutes=1,
            seconds=BAR_ABSENCE_CONFIRMATION_DELAY_SECONDS,
        )
        if confirmation_at > as_of:
            raise gap_error("live bar absence is not yet causally confirmed")
        imputed_count += 1
        if imputed_count > MAX_TOTAL_IMPUTED_BARS:
            raise gap_error("live bar absences exceed the fixed total bound")
        consecutive_imputed += 1
        if consecutive_imputed > MAX_CONSECUTIVE_IMPUTED_BARS:
            raise gap_error("live bar absences exceed the fixed consecutive bound")
        event_id = "live_bar_gap_" + canonical_sha256(
            {
                "contract": BAR_GAP_FILL_CONTRACT,
                "symbol": normalized_symbol,
                "feed": selected_feed,
                "start_at": expected_start,
                "immediate_prior_record_sha256": prior_record_sha256,
                "root_observed_record_sha256": root_observed_record_sha256,
            }
        )[:24]
        current = ImputedLiveMarketBar(
            event_id=event_id,
            symbol=normalized_symbol,
            start_at=expected_start,
            end_at=expected_start + timedelta(minutes=1),
            available_at=confirmation_at,
            open=prior_bar.close,
            high=prior_bar.close,
            low=prior_bar.close,
            close=prior_bar.close,
            volume=prior_bar.volume * 0,
            feed=selected_feed,
            sequence=index,
            immediate_prior_record_sha256=prior_record_sha256,
            root_observed_record_sha256=root_observed_record_sha256,
            absence_confirmation_at_utc=confirmation_at,
        )
        completed.append(current)
        prior_bar = current
        prior_record_sha256 = current.checksum

    fraction_bps = (
        0 if not completed else imputed_count * 10_000 // len(completed)
    )
    if fraction_bps > MAX_IMPUTED_FRACTION_BPS:
        raise gap_error("live bar absences exceed the fixed session fraction bound")
    evidence = summarize_live_bar_batch(completed)
    return NormalizedLiveBarBatch(tuple(completed), evidence)


__all__ = [
    "ImputedLiveMarketBar",
    "LiveBarGapError",
    "LiveBarBatchEvidence",
    "NormalizedLiveBarBatch",
    "bar_is_imputed",
    "bar_origin",
    "normalize_live_closed_bars",
    "summarize_live_bar_batch",
]
