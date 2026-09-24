"""Broker adapters: the paper Alpaca broker and an in-memory fake.

The Broker surface deliberately has no "cancel all" or "close all" call.
"""

from __future__ import annotations

import copy
import itertools
import uuid
from datetime import date, datetime, timedelta
from typing import Protocol

from trader.alpaca_rest import AlpacaError, AlpacaREST
from trader.timeutil import NY, iso


class Broker(Protocol):
    def account(self) -> dict: ...

    def calendar(self, start: date, end: date) -> list[dict]: ...

    def positions(self) -> list[dict]: ...

    def orders(self, after: datetime) -> list[dict]: ...

    def order_by_client_id(self, client_order_id: str) -> dict | None: ...

    def submit(self, payload: dict) -> dict: ...

    def cancel(self, order_id: str) -> bool: ...

    def asset(self, symbol: str) -> dict: ...


class AlpacaBroker:
    """Paper-only Alpaca broker (see trader.alpaca_rest.PAPER_TRADING_URL)."""

    def __init__(self, rest: AlpacaREST):
        self.rest = rest

    def account(self) -> dict:
        return self.rest.get_account()

    def calendar(self, start: date, end: date) -> list[dict]:
        return self.rest.get_calendar(start, end)

    def positions(self) -> list[dict]:
        return self.rest.list_positions()

    def orders(self, after: datetime) -> list[dict]:
        return self.rest.list_orders(status="all", after=after, limit=500, nested=True)

    def order_by_client_id(self, client_order_id: str) -> dict | None:
        return self.rest.get_order_by_client_id(client_order_id)

    def submit(self, payload: dict) -> dict:
        return self.rest.submit_order(payload)

    def cancel(self, order_id: str) -> bool:
        return self.rest.cancel_order(order_id)

    def asset(self, symbol: str) -> dict:
        return self.rest.get_asset(symbol)


def signed_qty(position: dict) -> float:
    qty = abs(float(position.get("qty") or 0.0))
    return -qty if position.get("side") == "short" else qty


# ----------------------------------------------------------------- fake
_WORKING = {"new", "accepted", "pending_new", "partially_filled", "held"}


class FakeBroker:
    """A small, deterministic Alpaca-like paper broker for tests/selftest.

    It supports limit/market/stop orders and OCO exits, fills against prices
    or bars fed by the caller, and tracks cash/positions/equity.
    """

    def __init__(self, clock, equity: float = 30_000.0, *, auto_fill: bool = True,
                 shorting_enabled: bool = True):
        self.clock = clock
        self.cash = float(equity)
        self.last_equity = float(equity)
        self.book: dict[str, dict] = {}  # symbol -> {"qty": signed, "avg": float}
        self.prices: dict[str, float] = {}
        self.orders_by_id: dict[str, dict] = {}
        self.by_cid: dict[str, str] = {}
        self.auto_fill = auto_fill
        self.shorting_enabled = shorting_enabled
        self.submitted: list[dict] = []
        self.fail_next_submit: Exception | None = None
        self.reject_symbols: set[str] = set()
        self.assets: dict[str, dict] = {}
        self._ids = itertools.count(1)

    # ---- Broker API
    def account(self) -> dict:
        equity = self.equity()
        gross = sum(abs(p["qty"]) * self.prices.get(s, p["avg"]) for s, p in self.book.items())
        return {"status": "ACTIVE", "equity": f"{equity:.2f}", "last_equity": f"{self.last_equity:.2f}",
                "cash": f"{self.cash:.2f}", "buying_power": f"{max(equity * 4 - gross, 0):.2f}",
                "shorting_enabled": self.shorting_enabled, "pattern_day_trader": False, "daytrade_count": 0}

    def calendar(self, start: date, end: date) -> list[dict]:
        rows, day = [], start
        while day <= end:
            if day.weekday() < 5:
                rows.append({"date": day.isoformat(), "open": "09:30", "close": "16:00"})
            day += timedelta(days=1)
        return rows

    def positions(self) -> list[dict]:
        out = []
        for symbol, p in self.book.items():
            if abs(p["qty"]) < 1e-9:
                continue
            price = self.prices.get(symbol, p["avg"])
            out.append({"symbol": symbol, "qty": f"{abs(p['qty']):g}", "side": "long" if p["qty"] > 0 else "short",
                        "avg_entry_price": f"{p['avg']:.4f}", "current_price": f"{price:.4f}",
                        "market_value": f"{p['qty'] * price:.2f}",
                        "unrealized_pl": f"{(price - p['avg']) * p['qty']:.2f}"})
        return out

    def orders(self, after: datetime) -> list[dict]:
        out = []
        for order in self.orders_by_id.values():
            if order.get("_parent"):
                continue
            if datetime.fromisoformat(order["submitted_at"].replace("Z", "+00:00")) > after:
                out.append(self._public(order))
        return sorted(out, key=lambda o: o["submitted_at"], reverse=True)

    def order_by_client_id(self, client_order_id: str) -> dict | None:
        oid = self.by_cid.get(client_order_id)
        return None if oid is None else self._public(self.orders_by_id[oid])

    def submit(self, payload: dict) -> dict:
        if self.fail_next_submit is not None:
            exc, self.fail_next_submit = self.fail_next_submit, None
            raise exc
        cid = payload.get("client_order_id")
        if not cid:
            raise AlpacaError("client_order_id required", status=422)
        if cid in self.by_cid:
            raise AlpacaError("client_order_id must be unique", status=422)
        symbol = payload["symbol"]
        if symbol in self.reject_symbols:
            raise AlpacaError(f"{symbol} rejected", status=403)
        qty = float(payload["qty"])
        if qty <= 0 or qty != int(qty):
            raise AlpacaError("qty must be a positive whole number", status=422)
        side = payload["side"]
        held = self.book.get(symbol, {"qty": 0.0})["qty"]
        if side == "sell" and held <= 0 and not self.shorting_enabled:
            raise AlpacaError("shorting disabled", status=403)
        closing = (side == "sell" and held > 0) or (side == "buy" and held < 0)
        if closing and payload.get("type") in ("market", "stop") or (closing and payload.get("order_class") == "oco"):
            reserved = sum(float(o["qty"]) - float(o["filled_qty"]) for o in self.orders_by_id.values()
                           if o["symbol"] == symbol and o["side"] == side and o["status"] in _WORKING
                           and not o.get("_parent"))
            available = abs(held) - reserved
            if qty > available:
                raise AlpacaError(f"insufficient qty available for order (requested: {qty:g}, available: "
                                  f"{max(available, 0):g})", status=403)
        order = self._new_order(payload, cid)
        if payload.get("order_class") == "oco":
            tp = float(payload["take_profit"]["limit_price"])
            sl = float(payload["stop_loss"]["stop_price"])
            if (side == "sell" and tp <= sl) or (side == "buy" and tp >= sl):
                raise AlpacaError("invalid oco prices", status=422)
            order["type"] = "limit"
            order["limit_price"] = f"{tp:.2f}"
            leg = self._new_order({"symbol": symbol, "qty": payload["qty"], "side": side, "type": "stop",
                                   "stop_price": f"{sl:.2f}", "time_in_force": payload["time_in_force"]},
                                  f"{cid}-leg")
            leg["_parent"] = order["id"]
            order["_legs"] = [leg["id"]]
        self.submitted.append(copy.deepcopy(payload))
        if self.auto_fill and symbol in self.prices:
            self._process(symbol, self.prices[symbol], self.prices[symbol], self.prices[symbol], self.prices[symbol])
        return self._public(self.orders_by_id[order["id"]])

    def cancel(self, order_id: str) -> bool:
        order = self.orders_by_id.get(order_id)
        if order is None or order["status"] not in _WORKING:
            return False
        self._set_status(order, "canceled")
        for leg_id in order.get("_legs", []):
            if self.orders_by_id[leg_id]["status"] in _WORKING:
                self._set_status(self.orders_by_id[leg_id], "canceled")
        if order.get("_parent"):
            parent = self.orders_by_id[order["_parent"]]
            if parent["status"] in _WORKING:
                self._set_status(parent, "canceled")
        return True

    def asset(self, symbol: str) -> dict:
        return self.assets.get(symbol, {"symbol": symbol, "status": "active", "tradable": True,
                                        "shortable": True, "easy_to_borrow": True})

    # ---- simulation hooks
    def equity(self) -> float:
        return self.cash + sum(p["qty"] * self.prices.get(s, p["avg"]) for s, p in self.book.items())

    def set_price(self, symbol: str, price: float) -> None:
        self.prices[symbol] = price
        self._process(symbol, price, price, price, price)

    def on_bar(self, symbol: str, o: float, h: float, low: float, c: float) -> None:
        self._process(symbol, o, h, low, c)
        self.prices[symbol] = c

    def start_day(self) -> None:
        self.last_equity = self.equity()

    def fill(self, client_order_id: str, price: float, qty: float | None = None) -> None:
        order = self.orders_by_id[self.by_cid[client_order_id]]
        self._fill(order, price, qty)

    # ---- internals
    def _new_order(self, payload: dict, cid: str) -> dict:
        oid = str(uuid.UUID(int=next(self._ids)))
        now = iso(self.clock.now())
        order = {
            "id": oid, "client_order_id": cid, "symbol": payload["symbol"], "side": payload["side"],
            "type": payload.get("type", "market"), "qty": str(payload["qty"]), "filled_qty": "0",
            "filled_avg_price": None, "status": "new", "limit_price": payload.get("limit_price"),
            "stop_price": payload.get("stop_price"), "order_class": payload.get("order_class", "simple"),
            "time_in_force": payload.get("time_in_force", "day"), "submitted_at": now, "created_at": now,
            "filled_at": None, "canceled_at": None,
        }
        self.orders_by_id[oid] = order
        self.by_cid[cid] = oid
        return order

    def _public(self, order: dict) -> dict:
        out = {k: v for k, v in order.items() if not k.startswith("_")}
        out["legs"] = [self._public(self.orders_by_id[i]) for i in order.get("_legs", [])] or None
        return copy.deepcopy(out)

    def _set_status(self, order: dict, status: str) -> None:
        order["status"] = status
        if status == "canceled":
            order["canceled_at"] = iso(self.clock.now())

    def _fill(self, order: dict, price: float, qty: float | None = None) -> None:
        total = float(order["qty"])
        already = float(order["filled_qty"])
        q = min(total - already, qty if qty is not None else total - already)
        if q <= 0:
            return
        signed = q if order["side"] == "buy" else -q
        pos = self.book.setdefault(order["symbol"], {"qty": 0.0, "avg": price})
        new_qty = pos["qty"] + signed
        if pos["qty"] == 0 or (pos["qty"] > 0) == (signed > 0):
            pos["avg"] = (pos["avg"] * abs(pos["qty"]) + price * q) / abs(new_qty) if new_qty else price
        elif abs(signed) > abs(pos["qty"]):
            pos["avg"] = price
        pos["qty"] = new_qty
        self.cash -= signed * price
        prev_avg = float(order["filled_avg_price"] or 0.0)
        order["filled_avg_price"] = f"{(prev_avg * already + price * q) / (already + q):.4f}"
        order["filled_qty"] = f"{already + q:g}"
        order["filled_at"] = iso(self.clock.now())
        order["status"] = "filled" if already + q >= total else "partially_filled"
        # Like Alpaca: once one side of an OCO starts filling, the other side is canceled.
        for sibling in self._siblings(order):
            if sibling["status"] in _WORKING:
                self._set_status(sibling, "canceled")

    def _siblings(self, order: dict) -> list[dict]:
        if order.get("_legs"):
            return [self.orders_by_id[i] for i in order["_legs"]]
        if order.get("_parent"):
            parent = self.orders_by_id[order["_parent"]]
            return [parent] + [self.orders_by_id[i] for i in parent.get("_legs", []) if i != order["id"]]
        return []

    def _process(self, symbol: str, o: float, h: float, low: float, c: float) -> None:
        # Stops are evaluated before limits so a bar touching both is a loss (conservative).
        ordered = sorted(self.orders_by_id.values(), key=lambda od: 0 if od["type"] == "stop" else 1)
        for order in ordered:
            if order["symbol"] != symbol or order["status"] not in _WORKING:
                continue
            kind, side = order["type"], order["side"]
            if kind == "market":
                self._fill(order, o)
            elif kind == "limit":
                limit = float(order["limit_price"])
                if side == "buy" and low <= limit:
                    self._fill(order, min(limit, o))
                elif side == "sell" and h >= limit:
                    self._fill(order, max(limit, o))
            elif kind == "stop":
                stop = float(order["stop_price"])
                if side == "sell" and low <= stop:
                    self._fill(order, min(stop, o))
                elif side == "buy" and h >= stop:
                    self._fill(order, max(stop, o))


def ny_today(clock) -> date:
    return clock.now().astimezone(NY).date()
