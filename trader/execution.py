"""Order management for bot-owned positions.

Lifecycle of a position row (see trader.ledger):

    pending --entry filled--> open --protective order fills--> closed
       |                        |
       +--timeout/reject--> canceled   +--exit requested--> closing --> closed

Rules:
* the ledger row is written before any order is sent (write-ahead);
* every order carries a deterministic client order id, so a restart or a
  timed-out request is reconciled by id instead of being resent blindly;
* protection (OCO take-profit + stop, or a plain stop) is placed as soon as an
  entry fills; if the protective order dies it is re-placed;
* exits cancel the bot's own protective order first, then send a market order
  for the bot's own quantity. Nothing here can touch other positions.
"""

from __future__ import annotations

import logging
import math
from dataclasses import dataclass
from datetime import date, datetime, timedelta

from trader.alpaca_rest import AlpacaError
from trader.broker import Broker, signed_qty
from trader.config import RiskConfig
from trader.ledger import Ledger, Position
from trader.strategies import BY_CODE, LONG, Signal
from trader.strategies import ALL as STRATEGIES
from trader.timeutil import NY, from_epoch, iso

log = logging.getLogger(__name__)

WORKING = {"new", "accepted", "pending_new", "partially_filled", "held", "accepted_for_bidding",
           "pending_cancel", "pending_replace", "calculated"}
DEAD = {"canceled", "expired", "rejected", "done_for_day", "suspended", "stopped", "replaced"}
MAX_PROTECT_ATTEMPTS = 5
MAX_EXIT_ATTEMPTS = 8


def entry_client_id(signal: Signal, session_date: date) -> str:
    code = STRATEGIES[signal.strategy].code
    t = from_epoch(signal.bar_ts).astimezone(NY)
    side = "L" if signal.side == LONG else "S"
    return f"t5-{session_date:%y%m%d}-{code}-{signal.symbol}-{t:%H%M}{side}-e"


def child_client_id(entry_cid: str, role: str, attempt: int) -> str:
    assert entry_cid.endswith("-e")
    return f"{entry_cid[:-1]}{role}{attempt}"


def is_bot_client_id(cid: str | None) -> bool:
    if not cid or not cid.startswith("t5-"):
        return False
    parts = cid.split("-")
    return len(parts) >= 6 and parts[2] in BY_CODE


def price_str(price: float) -> str:
    return f"{price:.2f}"


def round_price(price: float, up: bool) -> float:
    cents = price * 100.0
    return (math.ceil(cents - 1e-9) if up else math.floor(cents + 1e-9)) / 100.0


def _qty(value) -> float:
    try:
        return float(value or 0.0)
    except (TypeError, ValueError):
        return 0.0


def _avg(order: dict) -> float | None:
    value = order.get("filled_avg_price")
    return float(value) if value not in (None, "") else None


@dataclass(frozen=True)
class Fill:
    price: float
    reason: str


def protective_fill(order: dict) -> Fill | None:
    """A filled leg of the bot's protective order (OCO parent/leg or plain stop)."""
    candidates = [order] + list(order.get("legs") or [])
    for o in candidates:
        price = _avg(o)
        if o.get("status") == "filled" and price is not None:
            return Fill(price, "target" if o.get("type") == "limit" else "stop")
    return None


def is_working(order: dict) -> bool:
    candidates = [order] + list(order.get("legs") or [])
    return any(o.get("status") in WORKING for o in candidates)


def partial_fill(order: dict) -> tuple[float, float] | None:
    """(shares, average price) already filled across a protective order's parts."""
    shares, notional = 0.0, 0.0
    for o in [order] + list(order.get("legs") or []):
        q, price = _qty(o.get("filled_qty")), _avg(o)
        if q > 0 and price is not None:
            shares += q
            notional += q * price
    return (shares, notional / shares) if shares > 0 else None


class OrderManager:
    def __init__(self, broker: Broker, ledger: Ledger, cfg: RiskConfig, clock):
        self.broker = broker
        self.ledger = ledger
        self.cfg = cfg
        self.clock = clock
        self.last_prices: dict[str, float] = {}

    # ---------------------------------------------------------------- entry
    def submit_entry(self, signal: Signal, qty: int, price: float, session_date: date,
                     weight: float) -> Position | None:
        cid = entry_client_id(signal, session_date)
        existing = self.ledger.by_entry_cid(cid)
        if existing is not None:
            return existing
        long = signal.side == LONG
        collar = self.cfg.entry_collar_bps / 1e4
        limit = round_price(price * (1 + collar), up=True) if long else round_price(price * (1 - collar), up=False)
        payload = {
            "symbol": signal.symbol, "qty": str(int(qty)), "side": "buy" if long else "sell",
            "type": "limit", "time_in_force": "day", "limit_price": price_str(limit),
            "client_order_id": cid, "extended_hours": False,
        }
        now = self.clock.now()
        pos_id = self.ledger.add_pending(
            symbol=signal.symbol, side=signal.side, strategy=signal.strategy, style=signal.style,
            planned_qty=qty, entry_cid=cid, entry_limit=limit, stop=signal.stop, target=signal.target,
            session_date=session_date, weight=weight, signal=signal.to_dict(), now=now,
        )
        try:
            order = self.broker.submit(payload)
        except AlpacaError as exc:
            if exc.uncertain:
                found = self._safe_lookup(cid)
                if found is not None:
                    self.ledger.update(pos_id, entry_order_id=found.get("id"))
                else:
                    self.ledger.update(pos_id, notes="entry outcome uncertain; reconciling by client id")
                self.ledger.event("warn", "entry_uncertain", f"{cid}: {exc}")
                return self.ledger.get(pos_id)
            self.ledger.update(pos_id, status="canceled", closed_at=iso(now), notes=f"entry rejected: {exc}"[:300])
            self.ledger.event("warn", "entry_rejected", f"{signal.symbol} {signal.strategy}: {exc}")
            log.warning("entry rejected %s: %s", cid, exc)
            return None
        self.ledger.update(pos_id, entry_order_id=order.get("id"))
        self.ledger.event("info", "entry_sent", f"{signal.side} {qty} {signal.symbol} @ {limit:.2f} "
                          f"({signal.strategy}, stop {signal.stop:.2f}"
                          + (f", target {signal.target:.2f})" if signal.target else ")"))
        log.info("entry sent %s %s %s x%d limit %.2f", cid, signal.side, signal.symbol, qty, limit)
        return self.ledger.get(pos_id)

    # ----------------------------------------------------------------- sync
    def sync(self) -> None:
        active = self.ledger.active_positions()
        if not active:
            return
        now = self.clock.now()
        oldest = min(p.created_dt for p in active) - timedelta(days=1)
        try:
            index = self._index(self.broker.orders(after=oldest))
        except AlpacaError as exc:
            log.warning("order sync failed: %s", exc)
            return
        try:
            broker_qty: dict[str, float] | None = {p["symbol"]: signed_qty(p) for p in self.broker.positions()}
        except AlpacaError as exc:
            log.warning("position sync failed: %s", exc)
            broker_qty = None
        for pos in active:
            try:
                if pos.status == "pending":
                    self._sync_pending(pos, index, now)
                elif pos.status == "open":
                    self._sync_open(pos, index, broker_qty, now)
                elif pos.status == "closing":
                    self._sync_closing(pos, index, broker_qty, now)
            except AlpacaError as exc:
                log.warning("sync %s failed: %s", pos.entry_cid, exc)

    def _index(self, orders: list[dict]) -> dict[str, dict]:
        index: dict[str, dict] = {}
        for order in orders:
            cid = order.get("client_order_id")
            if cid:
                index[cid] = order
        return index

    def _lookup(self, index: dict[str, dict] | None, cid: str | None) -> dict | None:
        if not cid:
            return None
        if index is not None and cid in index:
            return index[cid]
        return self.broker.order_by_client_id(cid)

    def _safe_lookup(self, cid: str) -> dict | None:
        try:
            return self.broker.order_by_client_id(cid)
        except AlpacaError:
            return None

    def _sync_pending(self, pos: Position, index: dict, now: datetime) -> None:
        order = self._lookup(index, pos.entry_cid)
        age = (now - pos.created_dt).total_seconds()
        if order is None:
            if age > max(120, self.cfg.entry_timeout_seconds * 2):
                self.ledger.update(pos.id, status="canceled", closed_at=iso(now),
                                   notes="entry never reached the broker")
            return
        if not pos.entry_order_id:
            self.ledger.update(pos.id, entry_order_id=order.get("id"))
        status = order.get("status")
        filled = _qty(order.get("filled_qty"))
        if status == "filled" or (status in DEAD and filled > 0):
            self._opened(pos, filled, _avg(order) or pos.entry_limit or 0.0, now)
        elif status in DEAD:
            self.ledger.update(pos.id, status="canceled", closed_at=iso(now), notes=f"entry {status}")
        elif age >= self.cfg.entry_timeout_seconds:
            if self.broker.cancel(order["id"]):
                self.ledger.event("info", "entry_timeout", f"{pos.symbol} entry unfilled after {age:.0f}s; canceled")

    def _opened(self, pos: Position, qty: float, price: float, now: datetime) -> None:
        self.ledger.update(pos.id, status="open", qty=qty, entry_price=price, opened_at=iso(now))
        self.ledger.event("info", "entry_filled", f"{pos.side} {qty:g} {pos.symbol} @ {price:.2f} ({pos.strategy})")
        log.info("entry filled %s %s x%g @ %.2f", pos.entry_cid, pos.symbol, qty, price)
        refreshed = self.ledger.get(pos.id)
        if refreshed is not None:
            self._protect(refreshed, now)

    def _protect(self, pos: Position, now: datetime) -> None:
        if pos.protect_attempts >= MAX_PROTECT_ATTEMPTS:
            self.ledger.event("error", "protection_failed", f"{pos.symbol}: protection failed repeatedly; exiting")
            self.begin_exit(pos, "protection_failed")
            return
        last = self.last_prices.get(pos.symbol)
        if last is not None:
            through_stop = last <= pos.stop if pos.is_long else last >= pos.stop
            through_target = pos.target is not None and (last >= pos.target if pos.is_long else last <= pos.target)
            if through_stop or through_target:
                self.begin_exit(pos, "stop" if through_stop else "target")
                return
        attempt = pos.protect_attempts + 1
        cid = child_client_id(pos.entry_cid, "p", attempt)
        side = "sell" if pos.is_long else "buy"
        tif = "day" if pos.style == "intraday" else "gtc"
        stop = round_price(pos.stop, up=not pos.is_long)
        payload: dict = {"symbol": pos.symbol, "qty": str(int(pos.qty)), "side": side,
                         "time_in_force": tif, "client_order_id": cid}
        if pos.target is not None:
            target = round_price(pos.target, up=pos.is_long)
            payload.update({"type": "limit", "order_class": "oco",
                            "take_profit": {"limit_price": price_str(target)},
                            "stop_loss": {"stop_price": price_str(stop)}})
        else:
            payload.update({"type": "stop", "stop_price": price_str(stop)})
        self.ledger.update(pos.id, protect_cid=cid, protect_order_id=None, protect_attempts=attempt)
        try:
            order = self.broker.submit(payload)
        except AlpacaError as exc:
            if not exc.uncertain:
                self.ledger.event("warn", "protection_rejected", f"{pos.symbol} attempt {attempt}: {exc}")
                log.warning("protection rejected %s: %s", cid, exc)
            return
        self.ledger.update(pos.id, protect_order_id=order.get("id"))

    def _settle_partial(self, pos: Position, prot: dict, now: datetime) -> Position | None:
        """Handle a protective order that filled only part of the position.

        Alpaca cancels the other side of an OCO as soon as one side starts
        filling, so the unfilled shares have no stop. Cancel the remainder,
        book the filled shares, and return the reduced position so the caller
        can protect (or exit) exactly what is still held. Returns None while a
        cancel is still settling."""
        if is_working(prot):
            for o in [prot] + list(prot.get("legs") or []):
                if o.get("status") in WORKING and o.get("id"):
                    self.broker.cancel(o["id"])
            refreshed = self._safe_lookup(pos.protect_cid) if pos.protect_cid else None
            if refreshed is None or is_working(refreshed):
                return None
            prot = refreshed
        done = partial_fill(prot)
        if done is None:
            return pos
        shares, price = done
        entry = pos.entry_price or price
        per_share = (price - entry) if pos.is_long else (entry - price)
        remaining = max(pos.qty - shares, 0.0)
        self.ledger.update(pos.id, qty=remaining, partial_qty=pos.partial_qty + shares,
                           partial_pnl=pos.partial_pnl + per_share * shares,
                           protect_cid=None, protect_order_id=None)
        self.ledger.event("info", "partial_exit", f"{pos.symbol}: {shares:g} of {pos.qty:g} shares filled at "
                          f"{price:.2f} by the protective order; {remaining:g} left and re-protected")
        return self.ledger.get(pos.id)

    def _sync_open(self, pos: Position, index: dict, broker_qty: dict | None, now: datetime) -> None:
        prot = self._lookup(index, pos.protect_cid)
        if prot is not None:
            fill = protective_fill(prot)
            if fill is not None:
                self._closed(pos, fill.price, fill.reason, now)
                return
            if partial_fill(prot) is not None:
                settled = self._settle_partial(pos, prot, now)
                if settled is None:
                    return  # remainder cancel still settling
                pos, prot = settled, None
        if broker_qty is not None and abs(broker_qty.get(pos.symbol, 0.0)) < 1e-9:
            fresh = self._safe_lookup(pos.protect_cid) if pos.protect_cid else None
            fill = protective_fill(fresh) if fresh else None
            if fill is not None:
                self._closed(pos, fill.price, fill.reason, now)
            else:
                price = self.last_prices.get(pos.symbol) or pos.entry_price or 0.0
                self._closed(pos, price, "broker_flat", now, note="position closed outside the bot")
            return
        if prot is None or not is_working(prot):
            if pos.protect_cid and prot is None and not pos.protect_order_id:
                # A protective submit may still be in flight/uncertain; give it one sync.
                if (now - (datetime.fromisoformat(pos.opened_at.replace("Z", "+00:00")) if pos.opened_at
                           else pos.created_dt)).total_seconds() < 20:
                    return
            self._protect(pos, now)

    # ----------------------------------------------------------------- exit
    def begin_exit(self, pos: Position, reason: str) -> None:
        if pos.status == "pending":
            order = self._safe_lookup(pos.entry_cid)
            if order is not None and order.get("status") in WORKING:
                self.broker.cancel(order["id"])
            return
        if pos.status != "open":
            return
        self.ledger.update(pos.id, status="closing", exit_reason=reason)
        self.ledger.event("info", "exit_requested", f"{pos.symbol} ({pos.strategy}): {reason}")
        refreshed = self.ledger.get(pos.id)
        if refreshed is not None:
            try:
                self._sync_closing(refreshed, None, None, self.clock.now())
            except AlpacaError as exc:
                log.warning("exit %s deferred: %s", pos.entry_cid, exc)

    def _sync_closing(self, pos: Position, index: dict | None, broker_qty: dict | None, now: datetime) -> None:
        prot = self._lookup(index, pos.protect_cid)
        if prot is not None and pos.protect_cid:
            fill = protective_fill(prot)
            if fill is not None:
                self._closed(pos, fill.price, fill.reason, now)
                return
            if is_working(prot):
                for o in [prot] + list(prot.get("legs") or []):
                    if o.get("status") in WORKING and o.get("id"):
                        self.broker.cancel(o["id"])
                prot = self._safe_lookup(pos.protect_cid)
                if prot is not None:
                    fill = protective_fill(prot)
                    if fill is not None:
                        self._closed(pos, fill.price, fill.reason, now)
                        return
                    if is_working(prot):
                        return  # wait for the cancel to settle
            if prot is not None and partial_fill(prot) is not None:
                settled = self._settle_partial(pos, prot, now)
                if settled is None:
                    return
                pos = settled
        if pos.exit_cid:
            ex = self._lookup(index, pos.exit_cid)
            if ex is not None:
                price = _avg(ex)
                if ex.get("status") == "filled" and price is not None:
                    self._closed(pos, price, pos.exit_reason or "exit", now)
                    return
                if ex.get("status") not in DEAD:
                    return  # still working
        if broker_qty is not None and abs(broker_qty.get(pos.symbol, 0.0)) < 1e-9:
            price = self.last_prices.get(pos.symbol) or pos.entry_price or 0.0
            self._closed(pos, price, pos.exit_reason or "broker_flat", now, note="flat at broker before exit fill")
            return
        if pos.exit_attempts >= MAX_EXIT_ATTEMPTS:
            if pos.exit_attempts == MAX_EXIT_ATTEMPTS:
                self.ledger.event("error", "exit_failed", f"{pos.symbol}: exit failed {MAX_EXIT_ATTEMPTS} times")
                self.ledger.update(pos.id, exit_attempts=pos.exit_attempts + 1)
            return
        if broker_qty is None:
            try:
                broker_qty = {p["symbol"]: signed_qty(p) for p in self.broker.positions()}
            except AlpacaError:
                broker_qty = None
        qty = pos.qty
        if broker_qty is not None:
            held = abs(broker_qty.get(pos.symbol, 0.0))
            if held < 1e-9:
                price = self.last_prices.get(pos.symbol) or pos.entry_price or 0.0
                self._closed(pos, price, pos.exit_reason or "broker_flat", now, note="flat at broker before exit")
                return
            qty = min(pos.qty, held)  # never try to sell more than is actually held
            if qty < pos.qty:
                self.ledger.update(pos.id, qty=qty, notes=f"broker held {held:g} of {pos.qty:g} recorded shares")
                self.ledger.event("warn", "qty_mismatch", f"{pos.symbol}: broker holds {held:g}, ledger had "
                                  f"{pos.qty:g}; exiting {qty:g}")
                refreshed = self.ledger.get(pos.id)
                pos = refreshed if refreshed is not None else pos
        attempt = pos.exit_attempts + 1
        cid = child_client_id(pos.entry_cid, "x", attempt)
        payload = {"symbol": pos.symbol, "qty": str(int(qty)), "side": "sell" if pos.is_long else "buy",
                   "type": "market", "time_in_force": "day", "client_order_id": cid}
        self.ledger.update(pos.id, exit_cid=cid, exit_attempts=attempt)
        try:
            order = self.broker.submit(payload)
        except AlpacaError as exc:
            if not exc.uncertain:
                self.ledger.event("warn", "exit_rejected", f"{pos.symbol} attempt {attempt}: {exc}")
            return
        self.ledger.update(pos.id, exit_order_id=order.get("id"))
        price = _avg(order)
        if order.get("status") == "filled" and price is not None:
            self._closed(pos, price, pos.exit_reason or "exit", now)

    def retry_stuck_exits(self) -> int:
        """Give exits that ran out of attempts a fresh set (called at each session's open)."""
        count = 0
        for pos in self.ledger.active_positions():
            if pos.status == "closing" and pos.exit_attempts >= MAX_EXIT_ATTEMPTS:
                self.ledger.update(pos.id, exit_attempts=0, exit_cid=None, exit_order_id=None)
                self.ledger.event("warn", "exit_retry", f"{pos.symbol}: retrying a stuck exit at the new session")
                count += 1
        return count

    def _closed(self, pos: Position, price: float, reason: str, now: datetime, note: str | None = None) -> None:
        entry = pos.entry_price or price
        per_share = (price - entry) if pos.is_long else (entry - price)
        total_qty = pos.qty + pos.partial_qty
        pnl = pos.partial_pnl + per_share * pos.qty
        if total_qty > 0 and pos.partial_qty > 0:  # blended exit price across partial fills
            price = entry + pnl / total_qty if pos.is_long else entry - pnl / total_qty
        risk = abs(entry - pos.stop) * total_qty
        r = pnl / risk if risk > 0 else 0.0
        fields = dict(status="closed", qty=total_qty, exit_price=price, exit_reason=reason, closed_at=iso(now),
                      pnl=pnl, r_multiple=r)
        if note:
            fields["notes"] = note
        self.ledger.update(pos.id, **fields)
        self.ledger.event("info", "closed", f"{pos.symbol} {pos.side} {pos.qty:g} ({pos.strategy}) {reason}: "
                          f"{entry:.2f} -> {price:.2f}, P&L {pnl:+.2f} ({r:+.2f}R)")
        log.info("closed %s %s %s pnl %.2f (%.2fR)", pos.entry_cid, pos.symbol, reason, pnl, r)
