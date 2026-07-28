"""GET-only, broker-free shadow evaluation for the registered swing candidate.

This module deliberately has no trading, execution, intent, or storage imports.
It retrieves completed daily market bars through the existing fixed-origin
read-only transport and records counterfactual signals only.  SWING_V1 remains
``DISABLED_RESEARCH_ONLY`` and this module cannot promote it.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import hashlib
import json
from typing import Mapping, Protocol
import urllib.parse
from zoneinfo import ZoneInfo

from .domain import canonical_json, finite_decimal, require_symbol, require_utc
from .market_data_adapter import (
    DATA_ORIGIN,
    AlpacaMarketDataRest,
    ReadRequest,
)
from .swing_strategy import (
    REGISTERED_SWING_UNIVERSE,
    SWING_STRATEGY_ID,
    SWING_STRATEGY_VERSION,
    DailyBar,
    SwingConfig,
    evaluate_swing_signal,
)


UTC = timezone.utc
NEW_YORK = ZoneInfo("America/New_York")
SWING_SHADOW_SCHEMA = "swing_shadow_v1"
SWING_EXECUTION_AUTHORITY = "DISABLED_RESEARCH_ONLY"
STRATEGY_EDGE = "NO_EDGE_CLAIM"
LIVE_MONEY_AUTHORITY = "STRUCTURALLY_FORBIDDEN"
SWING_SHADOW_FEED = "iex"
SWING_SHADOW_HISTORY_DAYS = 450
SWING_SHADOW_BAR_LIMIT = 300


class SwingShadowError(RuntimeError):
    """A read-only swing shadow input or provider response failed closed."""


def _decimal(
    value: object,
    name: str,
    *,
    positive: bool = False,
    nonnegative: bool = False,
) -> Decimal:
    if isinstance(value, bool) or not isinstance(value, (Decimal, int, str)):
        raise SwingShadowError(f"{name} is invalid")
    try:
        return finite_decimal(
            value,
            name,
            positive=positive,
            nonnegative=nonnegative,
        )
    except (TypeError, ValueError) as exc:
        raise SwingShadowError(f"{name} is invalid") from exc


def _rfc3339(value: datetime) -> str:
    return require_utc(value, "timestamp").isoformat().replace("+00:00", "Z")


def _timestamp(value: object, name: str) -> datetime:
    if not isinstance(value, str) or not value:
        raise SwingShadowError(f"{name} is missing")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise SwingShadowError(f"{name} is invalid") from exc
    return require_utc(parsed, name)


def _record_sha256(record: Mapping[str, object]) -> str:
    try:
        encoded = json.dumps(
            record,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        ).encode("utf-8")
    except (TypeError, ValueError) as exc:
        raise SwingShadowError("daily bar record is not canonical JSON") from exc
    return hashlib.sha256(encoded).hexdigest()


def build_swing_daily_bars_request(
    symbol: str,
    *,
    observed_at_utc: datetime,
) -> ReadRequest:
    """Build the one approved IEX/raw/1Day GET used by swing shadow."""

    selected = require_symbol(symbol)
    if selected not in REGISTERED_SWING_UNIVERSE:
        raise SwingShadowError("symbol is outside the registered swing universe")
    observed = require_utc(observed_at_utc, "observed_at_utc")
    start = observed - timedelta(days=SWING_SHADOW_HISTORY_DAYS)
    query = urllib.parse.urlencode(
        {
            "timeframe": "1Day",
            "start": _rfc3339(start),
            "end": _rfc3339(observed),
            "limit": SWING_SHADOW_BAR_LIMIT,
            "feed": SWING_SHADOW_FEED,
            "sort": "desc",
            "adjustment": "raw",
        }
    )
    encoded_symbol = urllib.parse.quote(selected, safe="")
    return ReadRequest(
        DATA_ORIGIN,
        f"/v2/stocks/{encoded_symbol}/bars?{query}",
        "stock_bars",
    )


@dataclass(frozen=True, slots=True)
class SwingDailyBarBatch:
    symbol: str
    observed_at_utc: datetime
    received_at_utc: datetime
    bars: tuple[DailyBar, ...]
    source_request_sha256: str
    source_record_sha256s: tuple[str, ...]
    provider_request_id_sha256: str | None

    def __post_init__(self) -> None:
        selected = require_symbol(self.symbol)
        object.__setattr__(self, "symbol", selected)
        observed = require_utc(self.observed_at_utc, "observed_at_utc")
        received = require_utc(self.received_at_utc, "received_at_utc")
        object.__setattr__(self, "observed_at_utc", observed)
        object.__setattr__(self, "received_at_utc", received)
        if received < observed:
            raise SwingShadowError("provider receipt cannot precede shadow observation")
        if any(bar.symbol != selected for bar in self.bars):
            raise SwingShadowError("daily bar batch mixed symbols")
        if tuple(sorted(self.bars, key=lambda item: item.session_date)) != self.bars:
            raise SwingShadowError("daily bars must be chronological")
        if len({bar.session_date for bar in self.bars}) != len(self.bars):
            raise SwingShadowError("daily bar batch contains duplicate sessions")
        if len(self.bars) != len(self.source_record_sha256s):
            raise SwingShadowError("daily bar lineage count differs from bar count")
        for digest in (
            self.source_request_sha256,
            *self.source_record_sha256s,
        ):
            if (
                not isinstance(digest, str)
                or len(digest) != 64
                or any(character not in "0123456789abcdef" for character in digest)
            ):
                raise SwingShadowError("daily bar lineage hash is invalid")


class SwingDailyBarReader(Protocol):
    def fetch_completed_daily_bars(
        self,
        symbol: str,
        *,
        observed_at_utc: datetime,
    ) -> SwingDailyBarBatch: ...


class SwingDailyBarRest(AlpacaMarketDataRest):
    """Daily-bar projection over the existing fixed-origin GET-only transport."""

    def fetch_completed_daily_bars(
        self,
        symbol: str,
        *,
        observed_at_utc: datetime,
    ) -> SwingDailyBarBatch:
        selected = require_symbol(symbol)
        observed = require_utc(observed_at_utc, "observed_at_utc")
        request = build_swing_daily_bars_request(
            selected,
            observed_at_utc=observed,
        )
        raw, received, request_id = self._read(request)
        if not isinstance(raw, Mapping):
            raise SwingShadowError("daily bars response root is invalid")
        self._bind_symbol(raw, selected, strict=True)
        records_value = raw.get("bars")
        if records_value is None:
            records: list[object] = []
        elif isinstance(records_value, list):
            records = records_value
        else:
            raise SwingShadowError("daily bars response collection is invalid")

        cutoff_date = observed.astimezone(NEW_YORK).date()
        parsed: list[tuple[DailyBar, str]] = []
        seen_dates: set[object] = set()
        for value in records:
            if not isinstance(value, Mapping):
                raise SwingShadowError("daily bar record is invalid")
            record = {str(key): item for key, item in value.items()}
            event_at = _timestamp(record.get("t"), "daily bar timestamp")
            session_date = event_at.astimezone(NEW_YORK).date()
            if session_date > cutoff_date:
                raise SwingShadowError("daily bars response contains a future session")
            if session_date >= cutoff_date:
                # The current New York session is never treated as fully
                # closed. This conservative rule makes every decision causal
                # when the command runs during regular hours.
                continue
            if session_date in seen_dates:
                raise SwingShadowError("daily bars response contains duplicate sessions")
            seen_dates.add(session_date)
            bar = DailyBar(
                symbol=selected,
                session_date=session_date,
                open=_decimal(record.get("o"), "daily open", positive=True),
                high=_decimal(record.get("h"), "daily high", positive=True),
                low=_decimal(record.get("l"), "daily low", positive=True),
                close=_decimal(record.get("c"), "daily close", positive=True),
                volume=_decimal(
                    record.get("v", "0"),
                    "daily volume",
                    nonnegative=True,
                ),
            )
            parsed.append((bar, _record_sha256(record)))
        parsed.sort(key=lambda item: item[0].session_date)
        bars = tuple(item[0] for item in parsed)
        hashes = tuple(item[1] for item in parsed)
        request_hash = hashlib.sha256(request.url.encode("utf-8")).hexdigest()
        request_id_hash = (
            None
            if request_id is None
            else hashlib.sha256(request_id.encode("utf-8")).hexdigest()
        )
        return SwingDailyBarBatch(
            symbol=selected,
            observed_at_utc=observed,
            received_at_utc=received,
            bars=bars,
            source_request_sha256=request_hash,
            source_record_sha256s=hashes,
            provider_request_id_sha256=request_id_hash,
        )


def _decision_document(batch: SwingDailyBarBatch) -> Mapping[str, object]:
    if not batch.bars:
        return {
            "symbol": batch.symbol,
            "counterfactual_action": "STAND_ASIDE",
            "reason_codes": ["no_completed_daily_bars"],
            "completed_bar_count": 0,
            "latest_completed_session": None,
            "counterfactual_only": True,
            "order_plan": None,
            "source_request_sha256": batch.source_request_sha256,
            "source_record_sha256s": [],
            "provider_request_id_sha256": batch.provider_request_id_sha256,
            "data_received_at_utc": batch.received_at_utc,
        }
    signal = evaluate_swing_signal(
        batch.bars,
        config=SwingConfig(),
        position_open=False,
    )
    return {
        "symbol": batch.symbol,
        "counterfactual_action": signal.action.value,
        "reason_codes": list(signal.reason_codes),
        "completed_bar_count": len(batch.bars),
        "latest_completed_session": signal.evaluated_session_date.isoformat(),
        "close": signal.close,
        "sma_trend": signal.sma_trend,
        "rsi": signal.rsi,
        "atr": signal.atr,
        "counterfactual_stop_price": signal.stop_price,
        "counterfactual_only": True,
        "order_plan": None,
        "source_request_sha256": batch.source_request_sha256,
        "source_record_sha256s": list(batch.source_record_sha256s),
        "provider_request_id_sha256": batch.provider_request_id_sha256,
        "data_received_at_utc": batch.received_at_utc,
    }


def run_swing_shadow(
    *,
    reader: SwingDailyBarReader,
    observed_at_utc: datetime,
) -> dict[str, object]:
    """Evaluate the fixed universe without constructing any order authority."""

    observed = require_utc(observed_at_utc, "observed_at_utc")
    decisions = [
        _decision_document(
            reader.fetch_completed_daily_bars(
                symbol,
                observed_at_utc=observed,
            )
        )
        for symbol in sorted(REGISTERED_SWING_UNIVERSE)
    ]
    material: dict[str, object] = {
        "schema_version": SWING_SHADOW_SCHEMA,
        "status": "SHADOW_COMPLETE",
        "observed_at_utc": observed,
        "strategy_id": SWING_STRATEGY_ID,
        "strategy_version": SWING_STRATEGY_VERSION,
        "universe": sorted(REGISTERED_SWING_UNIVERSE),
        "feed": SWING_SHADOW_FEED,
        "timeframe": "1Day",
        "adjustment": "raw",
        "current_session_bar_policy": "EXCLUDED_UNCONDITIONALLY",
        "position_state_assumption": "FLAT_COUNTERFACTUAL_ONLY",
        "execution_authority": SWING_EXECUTION_AUTHORITY,
        "strategy_edge": STRATEGY_EDGE,
        "adaptive_champion": "NO_TRADE",
        "live_money_execution": LIVE_MONEY_AUTHORITY,
        "trading_clients_created": 0,
        "execution_adapters_created": 0,
        "order_intents_created": 0,
        "client_order_ids_created": 0,
        "orders_submitted": 0,
        "cancellations_submitted": 0,
        "replacements_submitted": 0,
        "position_mutations": 0,
        "decisions": decisions,
        "known_limitations": [
            "signals are counterfactual and do not manage open positions",
            "no execution-cost or outcome scoring is performed by this command",
            "IEX daily bars are not consolidated-tape evidence",
        ],
        "secret_values_included": False,
    }
    material["report_sha256"] = hashlib.sha256(
        canonical_json(material).encode("utf-8")
    ).hexdigest()
    return material


__all__ = [
    "LIVE_MONEY_AUTHORITY",
    "STRATEGY_EDGE",
    "SWING_EXECUTION_AUTHORITY",
    "SWING_SHADOW_BAR_LIMIT",
    "SWING_SHADOW_FEED",
    "SWING_SHADOW_HISTORY_DAYS",
    "SWING_SHADOW_SCHEMA",
    "SwingDailyBarBatch",
    "SwingDailyBarReader",
    "SwingDailyBarRest",
    "SwingShadowError",
    "build_swing_daily_bars_request",
    "run_swing_shadow",
]
