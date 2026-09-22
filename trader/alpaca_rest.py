"""Minimal Alpaca REST client.

Safety boundary: the ONLY trading base URL in this package is the fixed paper
endpoint below. There is no live endpoint, no endpoint override, and no
account-wide cancel/liquidate call (``DELETE /v2/orders`` or
``DELETE /v2/positions`` without an id is never issued).
"""

from __future__ import annotations

import logging
import re
import time
from datetime import date, datetime
from typing import Any, Callable, Iterable

import requests

from trader.timeutil import iso

PAPER_TRADING_URL = "https://paper-api.alpaca.markets"
DATA_URL = "https://data.alpaca.markets"

_ORDER_ID = re.compile(r"[A-Za-z0-9-]{8,64}")
_SYMBOL = re.compile(r"[A-Z][A-Z0-9.]{0,9}")

log = logging.getLogger(__name__)


class AlpacaError(RuntimeError):
    def __init__(self, message: str, *, status: int | None = None, code: Any = None,
                 transient: bool = False, uncertain: bool = False):
        super().__init__(message)
        self.status = status
        self.code = code
        self.transient = transient
        # True when a mutation may or may not have been applied (timeout / 5xx).
        self.uncertain = uncertain


def _check_symbol(symbol: str) -> str:
    if not _SYMBOL.fullmatch(symbol or ""):
        raise ValueError(f"invalid symbol {symbol!r}")
    return symbol


class AlpacaREST:
    def __init__(
        self,
        api_key: str,
        secret_key: str,
        *,
        session: requests.Session | None = None,
        timeout: tuple[float, float] = (5.0, 20.0),
        max_retries: int = 3,
        sleep: Callable[[float], None] = time.sleep,
    ):
        if not api_key or not secret_key:
            raise ValueError("Alpaca credentials are required")
        self._headers = {
            "APCA-API-KEY-ID": api_key,
            "APCA-API-SECRET-KEY": secret_key,
            "Accept": "application/json",
        }
        self._session = session or requests.Session()
        self._timeout = timeout
        self._max_retries = max_retries
        self._sleep = sleep
        self.request_count = 0

    def __repr__(self) -> str:  # never expose credentials
        return "AlpacaREST(paper)"

    # ------------------------------------------------------------------ core
    def _request(self, method: str, base: str, path: str, *, params: dict | None = None,
                 body: dict | None = None, mutation: bool = False) -> Any:
        if base not in (PAPER_TRADING_URL, DATA_URL):
            raise ValueError("unexpected Alpaca base URL")
        url = base + path
        attempts = self._max_retries + 1
        last_error: AlpacaError | None = None
        for attempt in range(attempts):
            self.request_count += 1
            try:
                resp = self._session.request(method, url, params=params, json=body,
                                             headers=self._headers, timeout=self._timeout)
            except (requests.Timeout, requests.ConnectionError) as exc:
                last_error = AlpacaError(f"{method} {path}: network {type(exc).__name__}",
                                         transient=True, uncertain=mutation)
                if mutation:
                    raise last_error from None  # caller reconciles by client_order_id
                self._backoff(attempt)
                continue
            status = resp.status_code
            if status == 429:
                # Rate limited: the request was not processed, so retrying is safe.
                last_error = AlpacaError(f"{method} {path}: rate limited", status=429, transient=True)
                self._backoff(attempt, resp.headers.get("Retry-After"))
                continue
            if status >= 500:
                last_error = AlpacaError(f"{method} {path}: server error {status}", status=status,
                                         transient=True, uncertain=mutation)
                if mutation:
                    raise last_error
                self._backoff(attempt)
                continue
            if status == 204 or not resp.content:
                return None
            if status >= 400:
                code, message = None, resp.text[:200]
                try:
                    payload = resp.json()
                    code = payload.get("code")
                    message = str(payload.get("message", message))[:200]
                except ValueError:
                    pass
                raise AlpacaError(f"{method} {path}: {status} {message}", status=status, code=code)
            try:
                return resp.json()
            except ValueError:
                raise AlpacaError(f"{method} {path}: invalid JSON response", status=status) from None
        assert last_error is not None
        raise last_error

    def _backoff(self, attempt: int, retry_after: str | None = None) -> None:
        delay = min(8.0, 0.5 * (2 ** attempt))
        if retry_after:
            try:
                delay = max(delay, min(30.0, float(retry_after)))
            except ValueError:
                pass
        self._sleep(delay)

    # ------------------------------------------------------- trading (paper)
    def get_account(self) -> dict:
        return self._request("GET", PAPER_TRADING_URL, "/v2/account")

    def get_clock(self) -> dict:
        return self._request("GET", PAPER_TRADING_URL, "/v2/clock")

    def get_calendar(self, start: date, end: date) -> list[dict]:
        return self._request("GET", PAPER_TRADING_URL, "/v2/calendar",
                             params={"start": start.isoformat(), "end": end.isoformat()}) or []

    def list_positions(self) -> list[dict]:
        return self._request("GET", PAPER_TRADING_URL, "/v2/positions") or []

    def list_orders(self, *, status: str = "all", after: datetime | None = None,
                    limit: int = 500, nested: bool = True, direction: str = "desc") -> list[dict]:
        params: dict[str, Any] = {"status": status, "limit": limit, "nested": str(nested).lower(),
                                  "direction": direction}
        if after is not None:
            params["after"] = iso(after)
        return self._request("GET", PAPER_TRADING_URL, "/v2/orders", params=params) or []

    def get_order_by_client_id(self, client_order_id: str) -> dict | None:
        try:
            return self._request("GET", PAPER_TRADING_URL, "/v2/orders:by_client_order_id",
                                 params={"client_order_id": client_order_id})
        except AlpacaError as exc:
            if exc.status == 404:
                return None
            raise

    def submit_order(self, payload: dict) -> dict:
        if not payload.get("client_order_id"):
            raise ValueError("every order needs a deterministic client_order_id")
        _check_symbol(payload.get("symbol", ""))
        return self._request("POST", PAPER_TRADING_URL, "/v2/orders", body=payload, mutation=True)

    def cancel_order(self, order_id: str) -> bool:
        """Cancel ONE order by id. Returns False when it is no longer cancelable."""
        if not _ORDER_ID.fullmatch(order_id or ""):
            raise ValueError("cancel requires a specific order id")
        try:
            self._request("DELETE", PAPER_TRADING_URL, f"/v2/orders/{order_id}")
            return True
        except AlpacaError as exc:
            if exc.status in (404, 422):
                return False
            raise

    def get_asset(self, symbol: str) -> dict:
        return self._request("GET", PAPER_TRADING_URL, f"/v2/assets/{_check_symbol(symbol)}")

    # ----------------------------------------------------------- market data
    def get_bars(self, symbols: Iterable[str], timeframe: str, start: datetime, end: datetime | None = None,
                 *, feed: str, adjustment: str = "raw", limit: int = 10000) -> dict[str, list[dict]]:
        syms = [_check_symbol(s) for s in symbols]
        if not syms:
            return {}
        params: dict[str, Any] = {
            "symbols": ",".join(syms), "timeframe": timeframe, "start": iso(start),
            "limit": limit, "feed": feed, "adjustment": adjustment, "sort": "asc",
        }
        if end is not None:
            params["end"] = iso(end)
        out: dict[str, list[dict]] = {}
        for _ in range(500):  # hard page bound
            payload = self._request("GET", DATA_URL, "/v2/stocks/bars", params=params) or {}
            for symbol, rows in (payload.get("bars") or {}).items():
                out.setdefault(symbol, []).extend(rows or [])
            token = payload.get("next_page_token")
            if not token:
                return out
            params["page_token"] = token
        raise AlpacaError("bar pagination exceeded the page bound")

    def get_snapshots(self, symbols: Iterable[str], *, feed: str) -> dict[str, dict]:
        syms = [_check_symbol(s) for s in symbols]
        if not syms:
            return {}
        return self._request("GET", DATA_URL, "/v2/stocks/snapshots",
                             params={"symbols": ",".join(syms), "feed": feed}) or {}
