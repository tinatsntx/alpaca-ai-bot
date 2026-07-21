"""Compatibility shim for the removed autonomous model-to-order agent.

V4 strategy decisions are deterministic.  Provider models may classify a
bounded sentiment record in shadow mode, but cannot originate an order.
"""

from __future__ import annotations

from typing import Any


def get_trading_decision(*_args: object, **_kwargs: object) -> dict[str, Any]:
    """Return a fail-closed hold for callers of the legacy interface."""

    return {
        "action": "hold",
        "symbol": None,
        "quantity": None,
        "reasoning": "LEGACY_MODEL_ORDER_AUTHORITY_REMOVED",
        "confidence": 0.0,
    }
