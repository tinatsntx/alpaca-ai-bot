"""Disabled legacy broker interface.

The supported V4 adapter is constructed only by an explicit paper-integration
command after the central safety guard passes.  Importing this module performs
no network or credential access.
"""

from __future__ import annotations


class LegacyBrokerInterfaceDisabled(RuntimeError):
    pass


def _disabled() -> None:
    raise LegacyBrokerInterfaceDisabled(
        "Legacy broker helpers are disabled; use an explicit V4 paper command"
    )


def get_account() -> None:
    _disabled()


def get_positions() -> None:
    _disabled()


def get_bars(*_args: object, **_kwargs: object) -> None:
    _disabled()


def get_latest_price(*_args: object, **_kwargs: object) -> None:
    _disabled()


def is_market_open() -> None:
    _disabled()


def place_market_order(*_args: object, **_kwargs: object) -> None:
    _disabled()
