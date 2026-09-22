"""Position sizing and portfolio limits.

Rejections are per signal. Nothing in here can stop the whole day except the
explicit daily-loss stop.
"""

from __future__ import annotations

import math
from dataclasses import dataclass

from trader.config import RiskConfig
from trader.strategies.base import LONG, Signal


@dataclass(frozen=True)
class AccountState:
    equity: float
    last_equity: float  # equity at the prior session close (daily-loss baseline)
    buying_power: float
    shorting_enabled: bool = True
    pattern_day_trader: bool | None = None
    daytrade_count: int | None = None

    @staticmethod
    def from_alpaca(doc: dict) -> "AccountState":
        def num(key: str, default: float = 0.0) -> float:
            try:
                return float(doc.get(key) or default)
            except (TypeError, ValueError):
                return default
        equity = num("equity")
        return AccountState(
            equity=equity,
            last_equity=num("last_equity", equity) or equity,
            buying_power=num("buying_power"),
            shorting_enabled=bool(doc.get("shorting_enabled", False)),
            pattern_day_trader=doc.get("pattern_day_trader"),
            daytrade_count=int(doc["daytrade_count"]) if doc.get("daytrade_count") is not None else None,
        )

    @property
    def day_pnl(self) -> float:
        return self.equity - self.last_equity

    @property
    def day_pnl_pct(self) -> float:
        return self.day_pnl / self.last_equity if self.last_equity else 0.0


@dataclass(frozen=True)
class Exposure:
    symbol: str
    notional: float  # absolute market value


@dataclass(frozen=True)
class AssetInfo:
    tradable: bool = True
    shortable: bool = False
    easy_to_borrow: bool = False

    @staticmethod
    def from_alpaca(doc: dict) -> "AssetInfo":
        return AssetInfo(
            tradable=bool(doc.get("tradable")) and doc.get("status") == "active",
            shortable=bool(doc.get("shortable")),
            easy_to_borrow=bool(doc.get("easy_to_borrow")),
        )


@dataclass(frozen=True)
class Decision:
    approved: bool
    qty: int = 0
    reason: str = ""
    risk_dollars: float = 0.0
    notional: float = 0.0


class RiskManager:
    def __init__(self, cfg: RiskConfig):
        self.cfg = cfg

    def day_trading_allowed(self, account: AccountState) -> bool:
        return account.equity >= self.cfg.pdt_min_equity

    def daily_loss_hit(self, account: AccountState) -> bool:
        return account.equity <= account.last_equity * (1.0 - self.cfg.daily_loss_stop_pct)

    def size(self, signal: Signal, price: float, account: AccountState, exposures: list[Exposure],
             asset: AssetInfo | None, *, weight: float = 1.0, entries_today: int = 0,
             busy_symbols: set[str] | None = None) -> Decision:
        cfg = self.cfg
        if weight <= 0:
            return Decision(False, reason="strategy benched by nightly learning")
        if price < cfg.min_price:
            return Decision(False, reason=f"price {price:.2f} below minimum {cfg.min_price:.2f}")
        if asset is not None and not asset.tradable:
            return Decision(False, reason="asset not tradable")
        if signal.side != LONG:
            if not cfg.allow_short or not account.shorting_enabled:
                return Decision(False, reason="shorting disabled")
            if asset is None or not (asset.shortable and asset.easy_to_borrow):
                return Decision(False, reason="not shortable / not easy to borrow")
        if signal.style == "intraday" and not self.day_trading_allowed(account):
            return Decision(False, reason=f"equity below {cfg.pdt_min_equity:,.0f}: day trades paused (PDT guard)")
        if busy_symbols and signal.symbol in busy_symbols:
            return Decision(False, reason="symbol already has a bot position or order")
        if len(exposures) >= cfg.max_positions:
            return Decision(False, reason=f"max {cfg.max_positions} positions reached")
        if signal.style == "intraday" and len(exposures) >= cfg.max_positions - cfg.swing_reserved_slots:
            return Decision(False, reason="last slot kept free for swing entries")
        limit = cfg.max_swing_entries_per_day if signal.style == "swing" else cfg.max_entries_per_day
        if entries_today >= limit:
            return Decision(False, reason=f"daily {signal.style} entry limit ({limit}) reached")
        risk_per_share = abs(price - signal.stop)
        stop_bps = risk_per_share / price * 1e4 if price > 0 else 0.0
        if (signal.side == LONG and signal.stop >= price) or (signal.side != LONG and signal.stop <= price):
            return Decision(False, reason="price already through the stop")
        if not (cfg.min_stop_bps <= stop_bps <= cfg.max_stop_bps):
            return Decision(False, reason=f"stop distance {stop_bps:.0f} bps outside limits")
        # A learned weight below 1 shrinks the position; above 1 it only raises priority.
        scale = min(max(weight, 0.0), 1.0)
        risk_dollars = account.equity * cfg.risk_per_trade_pct * scale
        qty_risk = math.floor(risk_dollars / risk_per_share)
        qty_notional = math.floor(account.equity * cfg.max_position_pct * scale / price)
        gross = sum(e.notional for e in exposures)
        qty_gross = math.floor(max(account.equity * cfg.max_gross_exposure_pct - gross, 0.0) / price)
        qty_bp = math.floor(max(account.buying_power, 0.0) * 0.95 / price)
        qty = min(qty_risk, qty_notional, qty_gross, qty_bp)
        if qty < 1:
            limits = {"risk": qty_risk, "position cap": qty_notional, "gross cap": qty_gross, "buying power": qty_bp}
            binding = min(limits, key=lambda k: limits[k])
            return Decision(False, reason=f"size rounds to 0 shares ({binding})")
        return Decision(True, qty=int(qty), reason="approved", risk_dollars=qty * risk_per_share,
                        notional=qty * price)
