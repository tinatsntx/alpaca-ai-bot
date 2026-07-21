"""Offline-safe compatibility shim for the retired live X helper."""

from __future__ import annotations

from typing import Any, Iterable


def get_x_sentiment(
    symbols: Iterable[str],
    *_args: object,
    **_kwargs: object,
) -> dict[str, str]:
    """Never fetch implicitly; V4 retrieval requires an explicit bounded source."""

    return {str(symbol).upper(): "[sentiment shadow unavailable]" for symbol in symbols}


def format_sentiment_for_prompt(sentiment_dict: dict[str, Any]) -> str:
    del sentiment_dict
    return "Sentiment is isolated and unavailable to the legacy order prompt."
