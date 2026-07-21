#!/usr/bin/env python3
"""Run the complete test suite with non-loopback network access denied."""

from __future__ import annotations

from contextlib import contextmanager
import ipaddress
import os
from pathlib import Path
import socket
import sys
import unittest
from typing import Iterator


_DEFAULT_TIMEOUT = object()


class OfflineNetworkError(RuntimeError):
    pass


def _host_is_loopback(host: object) -> bool:
    if isinstance(host, bytes):
        try:
            host = host.decode("ascii")
        except UnicodeDecodeError:
            return False
    if not isinstance(host, str):
        return False
    normalized = host.strip().lower().rstrip(".")
    if normalized == "localhost":
        return True
    try:
        return ipaddress.ip_address(normalized).is_loopback
    except ValueError:
        return False


def _address_is_loopback(address: object) -> bool:
    return bool(
        isinstance(address, tuple)
        and address
        and _host_is_loopback(address[0])
    )


@contextmanager
def deny_non_loopback_network() -> Iterator[None]:
    original_connect = socket.socket.connect
    original_connect_ex = socket.socket.connect_ex
    original_create_connection = socket.create_connection

    def guarded_connect(instance: socket.socket, address: object) -> object:
        if not _address_is_loopback(address):
            raise OfflineNetworkError("non-loopback network access is disabled in CI")
        return original_connect(instance, address)  # type: ignore[arg-type]

    def guarded_connect_ex(instance: socket.socket, address: object) -> int:
        if not _address_is_loopback(address):
            raise OfflineNetworkError("non-loopback network access is disabled in CI")
        return original_connect_ex(instance, address)  # type: ignore[arg-type]

    def guarded_create_connection(
        address: tuple[str, int],
        timeout: float | None | object = _DEFAULT_TIMEOUT,
        source_address: tuple[str, int] | None = None,
        *,
        all_errors: bool = False,
    ) -> socket.socket:
        if not _address_is_loopback(address):
            raise OfflineNetworkError("non-loopback network access is disabled in CI")
        if timeout is _DEFAULT_TIMEOUT:
            return original_create_connection(
                address,
                source_address=source_address,
                all_errors=all_errors,
            )
        return original_create_connection(
            address,
            timeout,  # type: ignore[arg-type]
            source_address,
            all_errors=all_errors,
        )

    socket.socket.connect = guarded_connect  # type: ignore[method-assign]
    socket.socket.connect_ex = guarded_connect_ex  # type: ignore[method-assign]
    socket.create_connection = guarded_create_connection
    try:
        yield
    finally:
        socket.socket.connect = original_connect  # type: ignore[method-assign]
        socket.socket.connect_ex = original_connect_ex  # type: ignore[method-assign]
        socket.create_connection = original_create_connection


def build_suite(root: Path) -> unittest.TestSuite:
    resolved_root = str(root.resolve())
    if resolved_root not in sys.path:
        sys.path.insert(0, resolved_root)
    loader = unittest.TestLoader()
    suite = unittest.TestSuite()
    suite.addTests(
        loader.discover(
            str(root / "tests"),
            pattern="test*.py",
            top_level_dir=resolved_root,
        )
    )
    suite.addTests(loader.loadTestsFromNames(("test_connection", "test_x_sentiment")))
    return suite


def main() -> int:
    if os.environ.get("AAB4_CI_OFFLINE") != "true":
        print("AAB4_CI_OFFLINE=true is required", file=sys.stderr)
        return 2
    root = Path(__file__).resolve().parents[1]
    with deny_non_loopback_network():
        result = unittest.TextTestRunner(verbosity=1).run(build_suite(root))
    return 0 if result.wasSuccessful() else 1


if __name__ == "__main__":
    raise SystemExit(main())
