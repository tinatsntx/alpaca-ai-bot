"""Strict bounded loader for deterministic replay fixtures."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any, Mapping

from .data import EventEnvelope, canonical_json, require_feed
from .market_calendar import OfficialSessionCalendar, session_from_eastern
from .replay import SCENARIOS, ReplayClock, ReplayEngine, ReplayError, ReplayRiskSnapshot
from .strategy import OpeningRangeConfig, OpeningRangeMomentumStrategy, Regime, StrategyContext


MAX_FIXTURE_BYTES = 5 * 1024 * 1024
UTC = timezone.utc


def _reject_constant(value: str) -> None:
    raise ReplayError(f"non-finite fixture constant {value!r} is forbidden")


def _unique_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise ReplayError(f"duplicate fixture key {key!r}")
        result[key] = value
    return result


def _mapping(value: object, name: str) -> Mapping[str, Any]:
    if not isinstance(value, dict):
        raise ReplayError(f"{name} must be a JSON object")
    return value


def _exact_keys(value: Mapping[str, Any], expected: set[str], name: str) -> None:
    actual = set(value)
    if actual != expected:
        missing = sorted(expected - actual)
        unknown = sorted(actual - expected)
        raise ReplayError(f"{name} keys differ; missing={missing}, unknown={unknown}")


def _text(value: object, name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ReplayError(f"{name} must be a nonblank string")
    return value.strip()


def _integer(value: object, name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ReplayError(f"{name} must be an integer")
    return value


def _decimal(value: object, name: str) -> Decimal:
    if isinstance(value, (bool, float)):
        raise ReplayError(f"{name} must use an exact decimal string")
    try:
        result = Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError) as exc:
        raise ReplayError(f"{name} must be a decimal") from exc
    if not result.is_finite():
        raise ReplayError(f"{name} must be finite")
    return result


def _datetime(value: object, name: str) -> datetime:
    raw = _text(value, name)
    normalized = raw[:-1] + "+00:00" if raw.endswith("Z") else raw
    try:
        parsed = datetime.fromisoformat(normalized)
    except ValueError as exc:
        raise ReplayError(f"{name} must be ISO-8601") from exc
    if parsed.tzinfo is None:
        raise ReplayError(f"{name} must include an offset")
    return parsed.astimezone(UTC)


@dataclass(frozen=True, slots=True)
class LoadedReplay:
    engine: ReplayEngine
    events: tuple[EventEnvelope, ...]
    context: StrategyContext
    seed: int
    fixture_sha256: str


def load_replay_fixture(path: Path) -> LoadedReplay:
    path = path.resolve()
    if path.is_symlink() or not path.is_file():
        raise ReplayError("fixture must be a direct regular file")
    raw = path.read_bytes()
    if not 1 <= len(raw) <= MAX_FIXTURE_BYTES:
        raise ReplayError("fixture size is outside the allowed bound")
    try:
        document = json.loads(
            raw.decode("utf-8"),
            object_pairs_hook=_unique_object,
            parse_constant=_reject_constant,
        )
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ReplayError("fixture is not strict UTF-8 JSON") from exc
    root = _mapping(document, "fixture")
    _exact_keys(
        root,
        {
            "schema_version",
            "run_id",
            "correlation_id",
            "model_id",
            "feed",
            "seed",
            "scenario",
            "session",
            "strategy",
            "events",
        },
        "fixture",
    )
    if root["schema_version"] != 2:
        raise ReplayError("unsupported fixture schema")
    feed = require_feed(_text(root["feed"], "feed"))
    scenario_name = _text(root["scenario"], "scenario")
    if scenario_name not in SCENARIOS:
        raise ReplayError("fixture scenario is not allowlisted")

    session_doc = _mapping(root["session"], "session")
    _exact_keys(
        session_doc,
        {
            "date",
            "open",
            "close",
            "is_early_close",
            "calendar_name",
            "calendar_version",
            "source",
        },
        "session",
    )
    try:
        session_date = date.fromisoformat(_text(session_doc["date"], "session.date"))
        open_time = time.fromisoformat(_text(session_doc["open"], "session.open"))
        close_time = time.fromisoformat(_text(session_doc["close"], "session.close"))
    except ValueError as exc:
        raise ReplayError("session date/time is invalid") from exc
    if not isinstance(session_doc["is_early_close"], bool):
        raise ReplayError("session.is_early_close must be boolean")
    calendar_name = _text(session_doc["calendar_name"], "session.calendar_name")
    calendar_version = _text(session_doc["calendar_version"], "session.calendar_version")
    calendar_source = _text(session_doc["source"], "session.source")
    session = session_from_eastern(
        session_date,
        open_time=open_time,
        close_time=close_time,
        calendar_name=calendar_name,
        calendar_version=calendar_version,
        source=calendar_source,
        is_early_close=session_doc["is_early_close"],
    )
    calendar = OfficialSessionCalendar(
        (session,),
        covered_dates=(session_date,),
        calendar_name=calendar_name,
        calendar_version=calendar_version,
        source=calendar_source,
    )

    strategy_doc = _mapping(root["strategy"], "strategy")
    _exact_keys(
        strategy_doc,
        {
            "universe",
            "opening_range_minutes",
            "bar_interval_minutes",
            "signal_expiry_minutes",
            "breakout_buffer_bps",
            "max_quote_age_seconds",
            "max_feature_age_seconds",
            "max_spread_bps",
            "min_relative_volume",
            "relative_volume_lookback_bars",
            "regime_lookback_bars",
            "regime_trend_threshold_bps",
            "allowed_regimes",
            "stop_loss_bps",
            "take_profit_bps",
            "maximum_holding_minutes",
            "base_notional",
            "strategy_id",
            "strategy_version",
        },
        "strategy",
    )
    universe_raw = strategy_doc["universe"]
    regimes_raw = strategy_doc["allowed_regimes"]
    if not isinstance(universe_raw, list) or not isinstance(regimes_raw, list):
        raise ReplayError("strategy universe/regimes must be arrays")
    strategy_config = OpeningRangeConfig(
        expected_feed=feed,
        universe=tuple(_text(value, "strategy.universe") for value in universe_raw),
        opening_range=timedelta(
            minutes=_integer(strategy_doc["opening_range_minutes"], "opening_range_minutes")
        ),
        bar_interval=timedelta(
            minutes=_integer(strategy_doc["bar_interval_minutes"], "bar_interval_minutes")
        ),
        signal_expiry=timedelta(
            minutes=_integer(strategy_doc["signal_expiry_minutes"], "signal_expiry_minutes")
        ),
        breakout_buffer_bps=_decimal(strategy_doc["breakout_buffer_bps"], "breakout_buffer_bps"),
        max_quote_age=timedelta(
            seconds=_integer(strategy_doc["max_quote_age_seconds"], "max_quote_age_seconds")
        ),
        max_feature_age=timedelta(
            seconds=_integer(strategy_doc["max_feature_age_seconds"], "max_feature_age_seconds")
        ),
        max_spread_bps=_decimal(strategy_doc["max_spread_bps"], "max_spread_bps"),
        min_relative_volume=_decimal(
            strategy_doc["min_relative_volume"], "min_relative_volume"
        ),
        relative_volume_lookback=_integer(
            strategy_doc["relative_volume_lookback_bars"],
            "relative_volume_lookback_bars",
        ),
        regime_lookback=_integer(
            strategy_doc["regime_lookback_bars"], "regime_lookback_bars"
        ),
        regime_trend_threshold_bps=_decimal(
            strategy_doc["regime_trend_threshold_bps"],
            "regime_trend_threshold_bps",
        ),
        allowed_regimes=tuple(Regime(_text(value, "allowed_regime")) for value in regimes_raw),
        stop_loss_bps=_decimal(strategy_doc["stop_loss_bps"], "stop_loss_bps"),
        take_profit_bps=_decimal(strategy_doc["take_profit_bps"], "take_profit_bps"),
        maximum_holding_period=timedelta(
            minutes=_integer(
                strategy_doc["maximum_holding_minutes"], "maximum_holding_minutes"
            )
        ),
        base_notional=_decimal(strategy_doc["base_notional"], "base_notional"),
        strategy_id=_text(strategy_doc["strategy_id"], "strategy_id"),
        strategy_version=_text(strategy_doc["strategy_version"], "strategy_version"),
    )
    strategy = OpeningRangeMomentumStrategy(strategy_config, calendar)
    run_id = _text(root["run_id"], "run_id")
    correlation_id = _text(root["correlation_id"], "correlation_id")
    model_id = _text(root["model_id"], "model_id")
    lineage = hashlib.sha256(canonical_json(strategy_doc).encode("utf-8")).hexdigest()

    events_raw = root["events"]
    if not isinstance(events_raw, list) or not events_raw:
        raise ReplayError("fixture events must be a nonempty array")
    events: list[EventEnvelope] = []
    event_keys = {"event_id", "event_type", "symbol", "available_at", "sequence", "payload"}
    for index, value in enumerate(events_raw):
        item = _mapping(value, f"events[{index}]")
        _exact_keys(item, event_keys, f"events[{index}]")
        available = _datetime(item["available_at"], f"events[{index}].available_at")
        symbol = item["symbol"]
        if symbol is not None:
            symbol = _text(symbol, f"events[{index}].symbol").upper()
        sequence = _integer(item["sequence"], f"events[{index}].sequence")
        payload = _mapping(item["payload"], f"events[{index}].payload")
        events.append(
            EventEnvelope(
                event_id=_text(item["event_id"], f"events[{index}].event_id"),
                event_type=_text(item["event_type"], f"events[{index}].event_type"),
                schema_version="1",
                provider="alpaca_fixture",
                feed=feed,
                exchange_timestamp=available - timedelta(milliseconds=3),
                provider_received_at=available - timedelta(milliseconds=2),
                ingested_at=available - timedelta(milliseconds=1),
                available_at=available,
                run_id=run_id,
                session_id=session_date.isoformat(),
                code_version="v4_fixture",
                config_hash=lineage,
                risk_policy_hash=hashlib.sha256(b"offline_replay_policy_v4").hexdigest(),
                payload=payload,
                symbol=symbol,
                sequence=sequence,
                redaction_class="none",
                retention_class="test_fixture",
            )
        )

    context = StrategyContext(run_id, correlation_id, model_id)
    active_symbols = sorted({event.symbol for event in events if event.symbol is not None})
    if len(active_symbols) != 1:
        raise ReplayError("a bounded replay fixture must contain exactly one active symbol")
    active_symbol = active_symbols[0]
    if active_symbol not in strategy_config.universe:
        raise ReplayError("fixture event symbol is outside the declared strategy universe")
    engine = ReplayEngine(
        strategy=strategy,
        expected_feed=feed,
        scenario=SCENARIOS[scenario_name],
        clock=ReplayClock(events[0].available_at),
        risk_snapshot=ReplayRiskSnapshot(allowlisted_symbol=active_symbol),
    )
    return LoadedReplay(
        engine=engine,
        events=tuple(events),
        context=context,
        seed=_integer(root["seed"], "seed"),
        fixture_sha256=hashlib.sha256(raw).hexdigest(),
    )
