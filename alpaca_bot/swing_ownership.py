"""Shared-ledger ownership projection for the registered swing sleeve.

The broker reports account-level positions while the durable fill ledger keeps
run-level ownership.  This module is the single, read-only projection used by
both sleeves to prove which quantity belongs to ``swing_`` runs.  Unknown,
short, or broker-inconsistent quantities fail closed.
"""

from __future__ import annotations

from decimal import Decimal
from typing import Iterable, Mapping

from .domain import PositionSnapshot, require_symbol
from .storage import CoreStore


SWING_RUN_PREFIX = "swing_"


class SwingOwnershipError(RuntimeError):
    """The shared ledger cannot safely attribute account positions."""


def swing_run_ids(store: CoreStore) -> tuple[str, ...]:
    return tuple(
        sorted(
            {
                stored.intent.run_id
                for stored in store.list_intents()
                if stored.intent.run_id.startswith(SWING_RUN_PREFIX)
            }
        )
    )


def swing_owned_positions_by_run(
    store: CoreStore,
) -> Mapping[tuple[str, str], Decimal]:
    positions: dict[tuple[str, str], Decimal] = {}
    for run_id in swing_run_ids(store):
        for symbol, quantity in store.owned_positions(run_id).items():
            if quantity < 0:
                raise SwingOwnershipError("swing ownership contains a short position")
            if quantity:
                positions[(run_id, require_symbol(symbol))] = quantity
    return positions


def swing_owned_positions(store: CoreStore) -> Mapping[str, Decimal]:
    positions: dict[str, Decimal] = {}
    for (_run_id, symbol), quantity in swing_owned_positions_by_run(store).items():
        positions[symbol] = positions.get(symbol, Decimal("0")) + quantity
    return {symbol: quantity for symbol, quantity in positions.items() if quantity}


def non_swing_position_quantities(
    *,
    store: CoreStore,
    broker_positions: Iterable[PositionSnapshot],
) -> Mapping[str, Decimal]:
    broker: dict[str, Decimal] = {}
    for position in broker_positions:
        if position.quantity < 0:
            raise SwingOwnershipError("paper account contains a short position")
        if position.symbol in broker:
            raise SwingOwnershipError("paper broker returned duplicate positions")
        broker[position.symbol] = position.quantity
    swing = swing_owned_positions(store)
    for symbol, quantity in swing.items():
        if broker.get(symbol, Decimal("0")) < quantity:
            raise SwingOwnershipError(
                "broker quantity is below proven swing-owned quantity"
            )
    return {
        symbol: quantity - swing.get(symbol, Decimal("0"))
        for symbol, quantity in broker.items()
        if quantity - swing.get(symbol, Decimal("0")) != 0
    }


def swing_marked_exposure_by_symbol(
    *,
    store: CoreStore,
    broker_positions: Iterable[PositionSnapshot],
) -> Mapping[str, Decimal]:
    swing = swing_owned_positions(store)
    exposure: dict[str, Decimal] = {}
    seen: set[str] = set()
    for position in broker_positions:
        if position.symbol in seen:
            raise SwingOwnershipError("paper broker returned duplicate positions")
        seen.add(position.symbol)
        swing_quantity = swing.get(position.symbol, Decimal("0"))
        if swing_quantity == 0:
            continue
        if (
            position.quantity <= 0
            or swing_quantity > position.quantity
            or position.market_value is None
        ):
            raise SwingOwnershipError(
                "swing marked exposure cannot be proven from broker truth"
            )
        exposure[position.symbol] = (
            position.market_value * swing_quantity / position.quantity
        )
    if set(swing) != set(exposure):
        raise SwingOwnershipError("swing ledger position is absent from broker truth")
    return exposure


__all__ = [
    "SWING_RUN_PREFIX",
    "SwingOwnershipError",
    "non_swing_position_quantities",
    "swing_marked_exposure_by_symbol",
    "swing_owned_positions",
    "swing_owned_positions_by_run",
    "swing_run_ids",
]
