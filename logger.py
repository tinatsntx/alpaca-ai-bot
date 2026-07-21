"""Compatibility shim that refuses the legacy broad decision log schema."""

from __future__ import annotations

from typing import Any


def log_decision(
    decision: dict[str, Any],
    account_info: dict[str, Any],
    x_sentiment: dict[str, Any] | None = None,
    execution: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Return a minimized audit summary without persisting sensitive payloads."""

    del account_info, x_sentiment
    return {
        "event_type": "legacy_call_blocked",
        "action": str(decision.get("action", "hold")),
        "execution_status": str((execution or {}).get("reason_code", "not_attempted")),
    }
