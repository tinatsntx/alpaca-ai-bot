from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Iterable, Sequence

from .domain import Bar, Episode, SplitName


def _episode(
    episode_id: str,
    split: SplitName,
    closes: Sequence[float],
    *,
    start_day: int,
    shocks: Iterable[tuple[int, float, float]] = (),
) -> Episode:
    shock_map = {index: (high_factor, low_factor) for index, high_factor, low_factor in shocks}
    start = datetime(2026, 1, start_day, 14, 30, tzinfo=UTC)
    bars: list[Bar] = []
    previous = closes[0]
    for index, close in enumerate(closes):
        open_price = previous
        normal_high = max(open_price, close) * 1.0015
        normal_low = min(open_price, close) * 0.9985
        high_factor, low_factor = shock_map.get(index, (1.0, 1.0))
        bars.append(
            Bar(
                observed_at_utc=start + timedelta(minutes=index),
                open=open_price,
                high=normal_high * high_factor,
                low=normal_low * low_factor,
                close=close,
                volume=10_000 + index * 137,
            )
        )
        previous = close
    return Episode(episode_id=episode_id, split=split, bars=tuple(bars))


def build_demo_episodes() -> tuple[Episode, ...]:
    """Synthetic mechanics-only episodes with multiple regimes."""

    return (
        _episode(
            "train-trend",
            "train",
            (100, 100.1, 100.2, 100.15, 100.25, 100.8, 101.3, 101.8, 102.2, 102.5, 102.8),
            start_day=5,
        ),
        _episode(
            "train-fakeout",
            "train",
            (100, 100.05, 100.1, 100.08, 100.2, 100.9, 99.7, 99.2, 98.8, 99.1, 99.4),
            start_day=6,
            shocks=((5, 1.004, 1.0),),
        ),
        _episode(
            "validation-trend",
            "validation",
            (80, 80.1, 80.05, 80.2, 80.25, 80.7, 81.1, 81.4, 81.7, 81.9, 82.2),
            start_day=7,
        ),
        _episode(
            "validation-chop",
            "validation",
            (120, 120.1, 120.0, 120.15, 120.05, 120.5, 120.1, 120.45, 120.0, 120.2, 120.1),
            start_day=8,
        ),
        _episode(
            "holdout-reversal",
            "holdout",
            (60, 60.05, 60.1, 60.0, 60.2, 60.7, 60.9, 59.5, 58.5, 58.0, 57.5),
            start_day=9,
            shocks=((7, 1.0, 0.99),),
        ),
        _episode(
            "holdout-trend",
            "holdout",
            (150, 150.1, 150.2, 150.15, 150.3, 151.0, 151.8, 152.6, 153.2, 153.8, 154.0),
            start_day=10,
        ),
    )
