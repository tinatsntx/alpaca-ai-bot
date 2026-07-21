"""Fail-closed compatibility shim for the legacy decision executor."""

from __future__ import annotations

from typing import Any


def validate_and_size(
    _decision: dict[str, Any],
    account: object | None = None,
    positions: list[object] | None = None,
) -> tuple[bool, str, None]:
    del account, positions
    return False, "LEGACY_EXECUTION_INTERFACE_DISABLED", None


def execute_decision(
    decision: dict[str, Any],
    account: object | None = None,
    positions: list[object] | None = None,
) -> dict[str, Any]:
    del decision, account, positions
    return {
        "executed": False,
        "skipped": True,
        "reason_code": "LEGACY_EXECUTION_INTERFACE_DISABLED",
        "order_id": None,
    }
