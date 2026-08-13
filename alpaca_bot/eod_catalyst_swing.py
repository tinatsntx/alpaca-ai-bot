"""Frozen, brokerless EOD liquid-catalyst swing research lane.

``EOD_LIQUID_CATALYST_SWING_V1`` is hypothesis-as-code.  It consumes typed,
point-in-time observations after the official close, emits a denominator row
for every symbol, and ranks at most five shadow candidates.  It deliberately
contains no broker, account, order, position, credential, or live-routing API.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from decimal import Decimal
import hashlib
from statistics import median
from typing import Iterable, Mapping, Sequence
from zoneinfo import ZoneInfo

from .domain import (
    canonical_json,
    finite_decimal,
    require_identifier,
    require_symbol,
    require_utc,
)
from .market_calendar import MarketSession, OfficialSessionCalendar


STRATEGY_ID = "EOD_LIQUID_CATALYST_SWING_V1"
STRATEGY_VERSION = "1.0.0"
AUTHORITY = "SHADOW_ONLY"
NEW_YORK = ZoneInfo("America/New_York")
MINIMUM_PRICE = Decimal("10")
MINIMUM_MEDIAN_DOLLAR_VOLUME = Decimal("100000000")
MINIMUM_MEDIAN_SHARE_VOLUME = Decimal("1000000")
MINIMUM_ATR_FRACTION = Decimal("0.015")
MINIMUM_RETURN = Decimal("0.02")
MAXIMUM_RETURN = Decimal("0.15")
MINIMUM_RVOL = Decimal("2.0")
MAXIMUM_SPREAD_BPS = Decimal("20")
MAXIMUM_CANDIDATES = 5
MINIMUM_DENOMINATOR_ROWS = 40
RESEARCH_DELAY = timedelta(minutes=20)


class EodCatalystSwingError(ValueError):
    """The fixed research contract or its evidence was invalid."""


@dataclass(frozen=True, slots=True)
class DailyObservation:
    session_date: date
    open_price: Decimal
    high_price: Decimal
    low_price: Decimal
    close_price: Decimal
    volume: Decimal
    available_at_utc: datetime
    source_sha256: str
    feed: str = "sip"
    official_session: bool = True

    def __post_init__(self) -> None:
        if not isinstance(self.session_date, date) or isinstance(
            self.session_date, datetime
        ):
            raise TypeError("session_date must be a date")
        opened = finite_decimal(self.open_price, "open_price", positive=True)
        high = finite_decimal(self.high_price, "high_price", positive=True)
        low = finite_decimal(self.low_price, "low_price", positive=True)
        closed = finite_decimal(self.close_price, "close_price", positive=True)
        volume = finite_decimal(self.volume, "volume", nonnegative=True)
        if low > high or not low <= opened <= high or not low <= closed <= high:
            raise EodCatalystSwingError("daily OHLC values are inconsistent")
        if not _sha(self.source_sha256):
            raise EodCatalystSwingError("daily observation requires SHA-256 lineage")
        if self.feed != "sip":
            raise EodCatalystSwingError("EOD daily observations require delayed SIP")
        if self.official_session is not True:
            raise EodCatalystSwingError(
                "daily observations must bind an official exchange session"
            )
        object.__setattr__(self, "open_price", opened)
        object.__setattr__(self, "high_price", high)
        object.__setattr__(self, "low_price", low)
        object.__setattr__(self, "close_price", closed)
        object.__setattr__(self, "volume", volume)
        object.__setattr__(
            self,
            "available_at_utc",
            require_utc(self.available_at_utc, "available_at_utc"),
        )


@dataclass(frozen=True, slots=True)
class CatalystEvidence:
    article_id: str
    source_tier: str
    catalyst_tier: int
    materiality_score: int
    created_at_utc: datetime
    updated_at_utc: datetime
    available_at_utc: datetime
    classification: str
    correction_status: str
    filing_based_claim: bool
    sec_corroborated: bool
    sec_available_at_utc: datetime | None
    adverse_classification: str | None
    source_sha256s: tuple[str, ...]

    def __post_init__(self) -> None:
        require_identifier(self.article_id, "article_id")
        if self.source_tier != "PROFESSIONAL_ALPACA_NEWS":
            raise EodCatalystSwingError(
                "catalyst source must be professional Alpaca news"
            )
        if type(self.catalyst_tier) is not int or not 1 <= self.catalyst_tier <= 5:
            raise EodCatalystSwingError("catalyst_tier must be in [1, 5]")
        if (
            type(self.materiality_score) is not int
            or not 0 <= self.materiality_score <= 100
        ):
            raise EodCatalystSwingError("materiality_score must be in [0, 100]")
        created = require_utc(self.created_at_utc, "created_at_utc")
        updated = require_utc(self.updated_at_utc, "updated_at_utc")
        available = require_utc(self.available_at_utc, "available_at_utc")
        if updated < created or available < updated:
            raise EodCatalystSwingError("catalyst timestamps violate causal ordering")
        if self.correction_status not in {
            "ORIGINAL",
            "CORRECTED_RESOLVED",
            "UNRESOLVED",
        }:
            raise EodCatalystSwingError("correction_status is invalid")
        if self.adverse_classification not in {None, "DILUTION", "BANKRUPTCY"}:
            raise EodCatalystSwingError("adverse_classification is invalid")
        if self.classification not in {
            "EARNINGS",
            "GUIDANCE",
            "CONTRACT",
            "M_AND_A",
            "FDA",
            "SEC_FILING",
            "OTHER_MATERIAL",
            "AMBIGUOUS",
        }:
            raise EodCatalystSwingError("catalyst classification is invalid")
        if self.sec_available_at_utc is not None:
            object.__setattr__(
                self,
                "sec_available_at_utc",
                require_utc(self.sec_available_at_utc, "sec_available_at_utc"),
            )
        if self.sec_corroborated != (self.sec_available_at_utc is not None):
            raise EodCatalystSwingError(
                "SEC corroboration must carry an exact availability timestamp"
            )
        if not self.source_sha256s or any(
            not _sha(value) for value in self.source_sha256s
        ):
            raise EodCatalystSwingError("catalyst requires exact source lineage")


@dataclass(frozen=True, slots=True)
class StockSessionEvidence:
    symbol: str
    session: MarketSession
    asset_status: str
    asset_classification: str
    exchange: str
    tradable: bool
    symbol_change_status: str
    corporate_action_status: str
    history: tuple[DailyObservation, ...]
    catalysts: tuple[CatalystEvidence, ...]
    sector: str | None
    source_sha256s: tuple[str, ...]

    def __post_init__(self) -> None:
        object.__setattr__(self, "symbol", require_symbol(self.symbol))
        if self.asset_status not in {"ACTIVE", "INACTIVE"}:
            raise EodCatalystSwingError("asset_status is invalid")
        if self.asset_classification not in {
            "US_COMMON_STOCK",
            "ETF",
            "FUND",
            "WARRANT",
            "UNIT",
            "PREFERRED",
            "OTC",
            "UNKNOWN",
        }:
            raise EodCatalystSwingError("asset_classification is invalid")
        if self.symbol_change_status not in {"CLEAR", "UNRESOLVED"}:
            raise EodCatalystSwingError("symbol_change_status is invalid")
        if self.corporate_action_status not in {"CLEAR", "UNRESOLVED"}:
            raise EodCatalystSwingError("corporate_action_status is invalid")
        history = tuple(self.history)
        if history != tuple(sorted(history, key=lambda item: item.session_date)) or len(
            {item.session_date for item in history}
        ) != len(history):
            raise EodCatalystSwingError(
                "daily history must be unique and chronological"
            )
        if any(not _sha(value) for value in self.source_sha256s):
            raise EodCatalystSwingError("stock evidence lineage is invalid")
        object.__setattr__(self, "history", history)
        object.__setattr__(self, "catalysts", tuple(self.catalysts))


@dataclass(frozen=True, slots=True)
class DenominatorRow:
    symbol: str
    session_date: date
    sector: str | None
    accepted: bool
    rejection_reasons: tuple[str, ...]
    feature_values: Mapping[str, str | int | bool | None]
    primary_catalyst_sha256: str | None
    source_sha256s: tuple[str, ...]
    row_sha256: str


@dataclass(frozen=True, slots=True)
class RankedCandidate:
    rank: int
    symbol: str
    catalyst_tier: int
    materiality_score: int
    median_dollar_volume: Decimal
    rvol20: Decimal
    session_return: Decimal
    denominator_row_sha256: str


@dataclass(frozen=True, slots=True)
class EodResearchResult:
    strategy_id: str
    strategy_version: str
    authority: str
    session_date: date
    evaluated_at_utc: datetime
    denominator_rows: tuple[DenominatorRow, ...]
    candidates: tuple[RankedCandidate, ...]
    controls: Mapping[str, object]
    evidence_capacity_reached: bool
    execution_authority: Mapping[str, object]
    result_sha256: str


def research_due(session: MarketSession, observed_at_utc: datetime) -> bool:
    observed = require_utc(observed_at_utc, "observed_at_utc")
    return observed >= session.close_utc + RESEARCH_DELAY


def evaluate_session(
    observations: Iterable[StockSessionEvidence],
    *,
    session: MarketSession,
    evaluated_at_utc: datetime,
) -> EodResearchResult:
    evaluated = require_utc(evaluated_at_utc, "evaluated_at_utc")
    if not research_due(session, evaluated):
        raise EodCatalystSwingError(
            "research is not due until official close plus 20 minutes"
        )
    items = tuple(sorted(observations, key=lambda item: item.symbol))
    if not items or len({item.symbol for item in items}) != len(items):
        raise EodCatalystSwingError("session evidence must contain unique symbols")
    if any(item.session != session for item in items):
        raise EodCatalystSwingError(
            "stock evidence is bound to a different official session"
        )
    rows = tuple(_evaluate_symbol(item, evaluated) for item in items)
    accepted = [
        (_rank_material(item, row), row)
        for item, row in zip(items, rows)
        if row.accepted
    ]
    accepted.sort(key=lambda pair: pair[0][0])
    candidates = tuple(
        RankedCandidate(rank, row.symbol, *rank_material[1], row.row_sha256)
        for rank, (rank_material, row) in enumerate(
            accepted[:MAXIMUM_CANDIDATES], start=1
        )
    )
    controls = _controls(rows, candidates, session)
    material = {
        "strategy_id": STRATEGY_ID,
        "strategy_version": STRATEGY_VERSION,
        "authority": AUTHORITY,
        "session_date": session.session_date.isoformat(),
        "evaluated_at_utc": evaluated,
        "denominator_row_sha256s": [row.row_sha256 for row in rows],
        "candidate_symbols": [candidate.symbol for candidate in candidates],
        "controls": controls,
        "evidence_capacity_reached": len(rows) >= MINIMUM_DENOMINATOR_ROWS,
    }
    return EodResearchResult(
        STRATEGY_ID,
        STRATEGY_VERSION,
        AUTHORITY,
        session.session_date,
        evaluated,
        rows,
        candidates,
        controls,
        len(rows) >= MINIMUM_DENOMINATOR_ROWS,
        {
            "broker_clients_created": 0,
            "order_intents_created": 0,
            "orders_submitted": 0,
            "orders_canceled": 0,
            "orders_replaced": 0,
            "position_mutations": 0,
            "automatic_promotion": False,
            "live_money": "STRUCTURALLY_FORBIDDEN",
        },
        hashlib.sha256(canonical_json(material).encode("utf-8")).hexdigest(),
    )


def counterfactual_entry(
    *,
    candidate: RankedCandidate,
    next_session: MarketSession,
    quote_event_at_utc: datetime,
    quote_available_at_utc: datetime,
    bid: Decimal,
    ask: Decimal,
    trading_status: str,
    corporate_action_status: str,
    feed: str = "iex",
    quote_fresh: bool = True,
    first_eligible_quote_proven: bool = True,
) -> Mapping[str, object]:
    event = require_utc(quote_event_at_utc, "quote_event_at_utc")
    available = require_utc(quote_available_at_utc, "quote_available_at_utc")
    if available < event:
        raise EodCatalystSwingError("quote availability precedes its event")
    earliest = datetime.combine(
        next_session.session_date, time(9, 35), tzinfo=NEW_YORK
    ).astimezone(next_session.open_utc.tzinfo)
    reasons: list[str] = []
    bid_value = finite_decimal(bid, "bid", positive=True)
    ask_value = finite_decimal(ask, "ask", positive=True)
    if ask_value < bid_value:
        raise EodCatalystSwingError("quote is crossed")
    midpoint = (bid_value + ask_value) / Decimal(2)
    spread_bps = (ask_value - bid_value) / midpoint * Decimal(10_000)
    if event < earliest:
        reasons.append("BEFORE_09_35_ET")
    if not next_session.contains(event):
        reasons.append("OUTSIDE_OFFICIAL_SESSION")
    if spread_bps > MAXIMUM_SPREAD_BPS:
        reasons.append("SPREAD_ABOVE_20_BPS")
    if trading_status != "ACTIVE_TRADABLE":
        reasons.append("TRADING_STATUS_NOT_PROVEN")
    if corporate_action_status != "CLEAR":
        reasons.append("CORPORATE_ACTION_NOT_CLEAR")
    if feed != "iex":
        reasons.append("ENTRY_FEED_NOT_IEX")
    if quote_fresh is not True:
        reasons.append("ENTRY_QUOTE_NOT_FRESH")
    if first_eligible_quote_proven is not True:
        reasons.append("FIRST_ELIGIBLE_QUOTE_NOT_PROVEN")
    return {
        "symbol": candidate.symbol,
        "accepted": not reasons,
        "reason_codes": reasons,
        "entry_price": str(ask_value) if not reasons else None,
        "spread_bps": str(spread_bps),
        "quote_event_at_utc": event,
        "quote_available_at_utc": available,
        "exit_contract": {
            "stop_atr_multiple": "1",
            "target_atr_multiple": "2",
            "maximum_official_sessions": 3,
            "long_only": True,
        },
        "counterfactual_only": True,
        "broker_clients_created": 0,
        "orders_submitted": 0,
    }


def counterfactual_exit(
    *,
    entry_price: Decimal,
    atr20: Decimal,
    subsequent_sessions: Sequence[DailyObservation],
) -> Mapping[str, object]:
    entry = finite_decimal(entry_price, "entry_price", positive=True)
    atr = finite_decimal(atr20, "atr20", positive=True)
    sessions = tuple(subsequent_sessions)
    if not sessions or len(sessions) > 3:
        raise EodCatalystSwingError("exit simulation requires one to three sessions")
    if sessions != tuple(sorted(sessions, key=lambda item: item.session_date)):
        raise EodCatalystSwingError("exit sessions must be chronological")
    stop = entry - atr
    target = entry + Decimal(2) * atr
    for holding_period, observation in enumerate(sessions, start=1):
        if observation.low_price <= stop:
            return {
                "exit_reason": "ONE_ATR_STOP",
                "exit_price": str(stop),
                "holding_sessions": holding_period,
                "same_bar_conflict_policy": "STOP_FIRST_CONSERVATIVE",
            }
        if observation.high_price >= target:
            return {
                "exit_reason": "TWO_ATR_TARGET",
                "exit_price": str(target),
                "holding_sessions": holding_period,
                "same_bar_conflict_policy": "STOP_FIRST_CONSERVATIVE",
            }
    if len(sessions) == 3:
        return {
            "exit_reason": "THREE_OFFICIAL_SESSION_TIME_EXIT",
            "exit_price": str(sessions[-1].close_price),
            "holding_sessions": 3,
            "same_bar_conflict_policy": "STOP_FIRST_CONSERVATIVE",
        }
    return {
        "exit_reason": "OPEN_COUNTERFACTUAL",
        "exit_price": None,
        "holding_sessions": len(sessions),
        "same_bar_conflict_policy": "STOP_FIRST_CONSERVATIVE",
    }


def next_official_session(
    calendar: OfficialSessionCalendar, after: date
) -> MarketSession:
    if not isinstance(after, date) or isinstance(after, datetime):
        raise TypeError("after must be a date")
    for offset in range(1, 11):
        session = calendar.session_on(after + timedelta(days=offset))
        if session is not None:
            return session
    raise EodCatalystSwingError(
        "next official session is unavailable in calendar coverage"
    )


def macro_exclusion_shadow_comparison(
    *,
    decision_at_utc: datetime,
    authoritative_event_times_utc: Sequence[datetime],
) -> Mapping[str, bool]:
    decision = require_utc(decision_at_utc, "decision_at_utc")
    events = tuple(
        require_utc(value, "authoritative_event_time_utc")
        for value in authoritative_event_times_utc
    )
    return {
        f"within_{minutes}_minutes": any(
            abs((decision - event).total_seconds()) <= minutes * 60 for event in events
        )
        for minutes in (5, 15, 30, 60)
    }


def advancement_gate(
    *,
    chronological_oos_sessions: int,
    chronological_folds: int,
    untouched_final_sessions: int,
    denominator_rows: int,
    closed_primary_trades: int,
    base_expectancy: Decimal,
    stressed_expectancy: Decimal,
    severe_expectancy: Decimal,
    bootstrap_passed: bool,
    concentration_passed: bool,
    sensitivity_passed: bool,
    multiple_testing_passed: bool,
    dsr_passed: bool | None,
    pbo_passed: bool | None,
    causal_leakage_count: int,
) -> tuple[bool, tuple[str, ...]]:
    checks = {
        "OOS_SESSIONS_BELOW_60": chronological_oos_sessions >= 60,
        "CHRONOLOGICAL_FOLDS_BELOW_3": chronological_folds >= 3,
        "UNTOUCHED_FINAL_SESSIONS_BELOW_20": untouched_final_sessions >= 20,
        "DENOMINATOR_ROWS_BELOW_500": denominator_rows >= 500,
        "CLOSED_PRIMARY_TRADES_BELOW_50": closed_primary_trades >= 50,
        "BASE_EXPECTANCY_NOT_POSITIVE": base_expectancy > 0,
        "STRESSED_EXPECTANCY_NOT_POSITIVE": stressed_expectancy > 0,
        "SEVERE_EXPECTANCY_NOT_POSITIVE": severe_expectancy > 0,
        "BOOTSTRAP_GATE_FAILED": bootstrap_passed,
        "CONCENTRATION_GATE_FAILED": concentration_passed,
        "SENSITIVITY_GATE_FAILED": sensitivity_passed,
        "MULTIPLE_TESTING_GATE_FAILED": multiple_testing_passed,
        "DSR_GATE_UNAVAILABLE_OR_FAILED": dsr_passed is True,
        "PBO_GATE_UNAVAILABLE_OR_FAILED": pbo_passed is True,
        "CAUSAL_LEAKAGE_DETECTED": causal_leakage_count == 0,
    }
    reasons = tuple(key for key, passed in checks.items() if not passed)
    return not reasons, reasons


def _evaluate_symbol(item: StockSessionEvidence, evaluated: datetime) -> DenominatorRow:
    reasons: set[str] = set()
    if item.asset_status != "ACTIVE":
        reasons.add("ASSET_NOT_ACTIVE")
    if item.asset_classification != "US_COMMON_STOCK":
        reasons.add("SECURITY_TYPE_NOT_US_COMMON_STOCK")
    if item.exchange not in {"NYSE", "NASDAQ", "NYSE_ARCA", "NYSE_AMERICAN"}:
        reasons.add("EXCHANGE_NOT_APPROVED")
    if not item.tradable:
        reasons.add("ASSET_NOT_TRADABLE")
    if item.symbol_change_status != "CLEAR":
        reasons.add("SYMBOL_CHANGE_UNRESOLVED")
    if item.corporate_action_status != "CLEAR":
        reasons.add("CORPORATE_ACTION_UNRESOLVED")
    history = item.history
    features: dict[str, str | int | bool | None] = {"history_count": len(history)}
    primary: CatalystEvidence | None = None
    if (
        len(history) < 201
        or history[-1].session_date != item.session.session_date
        or any(bar.available_at_utc > evaluated for bar in history)
        or any(bar.official_session is not True for bar in history)
    ):
        reasons.add("INSUFFICIENT_201_SESSION_HISTORY")
    else:
        current = history[-1]
        prior = history[:-1]
        if current.available_at_utc > evaluated:
            reasons.add("DAILY_BAR_UNAVAILABLE_AT_EVALUATION")
        sma200 = sum((bar.close_price for bar in prior[-200:]), Decimal(0)) / Decimal(
            200
        )
        share_volumes = [bar.volume for bar in prior[-20:]]
        dollar_volumes = [bar.close_price * bar.volume for bar in prior[-20:]]
        med_share = Decimal(median(share_volumes))
        med_dollar = Decimal(median(dollar_volumes))
        true_ranges: list[Decimal] = []
        for previous, bar in zip(history[-21:-1], history[-20:]):
            true_ranges.append(
                max(
                    bar.high_price - bar.low_price,
                    abs(bar.high_price - previous.close_price),
                    abs(bar.low_price - previous.close_price),
                )
            )
        atr20 = sum(true_ranges, Decimal(0)) / Decimal(20)
        session_return = current.close_price / prior[-1].close_price - Decimal(1)
        range_size = current.high_price - current.low_price
        close_location = (
            Decimal(0)
            if range_size == 0
            else (current.close_price - current.low_price) / range_size
        )
        rvol20 = Decimal(0) if med_share == 0 else current.volume / med_share
        atr_fraction = atr20 / current.close_price
        features.update(
            {
                "close": str(current.close_price),
                "sma200": str(sma200),
                "atr20": str(atr20),
                "atr_fraction": str(atr_fraction),
                "session_return": str(session_return),
                "close_location": str(close_location),
                "rvol20": str(rvol20),
                "median_share_volume": str(med_share),
                "median_dollar_volume": str(med_dollar),
            }
        )
        if current.close_price < MINIMUM_PRICE:
            reasons.add("PRICE_BELOW_10")
        if med_dollar < MINIMUM_MEDIAN_DOLLAR_VOLUME:
            reasons.add("MEDIAN_DOLLAR_VOLUME_BELOW_100M")
        if med_share < MINIMUM_MEDIAN_SHARE_VOLUME:
            reasons.add("MEDIAN_SHARE_VOLUME_BELOW_1M")
        if current.close_price <= sma200:
            reasons.add("CLOSE_NOT_ABOVE_SMA200")
        if atr_fraction < MINIMUM_ATR_FRACTION:
            reasons.add("ATR20_BELOW_1_5_PERCENT")
        if not MINIMUM_RETURN <= session_return <= MAXIMUM_RETURN:
            reasons.add("SESSION_RETURN_OUTSIDE_2_TO_15_PERCENT")
        if close_location < Decimal("0.75"):
            reasons.add("CLOSE_NOT_IN_TOP_QUARTER")
        if rvol20 < MINIMUM_RVOL:
            reasons.add("RVOL20_BELOW_2")
    valid_catalysts = []
    catalyst_blockers: set[str] = set()
    vetoed = False
    for catalyst in item.catalysts:
        if catalyst.available_at_utc > evaluated:
            catalyst_blockers.add("CATALYST_UNAVAILABLE_AT_EVALUATION")
            continue
        if catalyst.correction_status == "UNRESOLVED":
            catalyst_blockers.add("CATALYST_CORRECTION_UNRESOLVED")
            vetoed = True
            continue
        if catalyst.adverse_classification in {"DILUTION", "BANKRUPTCY"}:
            catalyst_blockers.add(
                f"CATALYST_{catalyst.adverse_classification}_REJECTED"
            )
            vetoed = True
            continue
        if catalyst.classification == "AMBIGUOUS":
            catalyst_blockers.add("CATALYST_AMBIGUOUS")
            vetoed = True
            continue
        if catalyst.filing_based_claim and (
            not catalyst.sec_corroborated
            or catalyst.sec_available_at_utc is None
            or catalyst.sec_available_at_utc > evaluated
        ):
            catalyst_blockers.add("SEC_CORROBORATION_UNAVAILABLE")
            vetoed = True
            continue
        valid_catalysts.append(catalyst)
    if vetoed:
        reasons.update(catalyst_blockers)
        reasons.add("CATALYST_VETO_PRESENT")
    if not valid_catalysts or vetoed:
        reasons.update(catalyst_blockers)
        reasons.add("QUALIFIED_CAUSAL_CATALYST_ABSENT")
    else:
        primary = min(
            valid_catalysts,
            key=lambda value: (
                value.catalyst_tier,
                -value.materiality_score,
                value.article_id,
            ),
        )
    source_hashes = tuple(
        sorted(
            set(
                item.source_sha256s
                + tuple(bar.source_sha256 for bar in history)
                + tuple(
                    value
                    for catalyst in item.catalysts
                    for value in catalyst.source_sha256s
                )
            )
        )
    )
    material = {
        "strategy_id": STRATEGY_ID,
        "symbol": item.symbol,
        "session_date": item.session.session_date.isoformat(),
        "accepted": not reasons,
        "rejection_reasons": sorted(reasons),
        "feature_values": features,
        "primary_catalyst_sha256": None if primary is None else _catalyst_sha(primary),
        "source_sha256s": source_hashes,
    }
    digest = hashlib.sha256(canonical_json(material).encode("utf-8")).hexdigest()
    return DenominatorRow(
        item.symbol,
        item.session.session_date,
        item.sector,
        not reasons,
        tuple(sorted(reasons)),
        features,
        None if primary is None else _catalyst_sha(primary),
        source_hashes,
        digest,
    )


def _rank_material(
    item: StockSessionEvidence, row: DenominatorRow
) -> tuple[tuple[object, ...], tuple[int, int, Decimal, Decimal, Decimal]]:
    primary = min(
        (
            value
            for value in item.catalysts
            if _catalyst_sha(value) == row.primary_catalyst_sha256
        ),
        key=lambda value: value.article_id,
    )
    med_dollar = Decimal(str(row.feature_values["median_dollar_volume"]))
    rvol = Decimal(str(row.feature_values["rvol20"]))
    session_return = Decimal(str(row.feature_values["session_return"]))
    return (
        (
            primary.catalyst_tier,
            -primary.materiality_score,
            -med_dollar,
            -rvol,
            -session_return,
            item.symbol,
        ),
        (
            primary.catalyst_tier,
            primary.materiality_score,
            med_dollar,
            rvol,
            session_return,
        ),
    )


def _controls(
    rows: Sequence[DenominatorRow],
    candidates: Sequence[RankedCandidate],
    session: MarketSession,
) -> Mapping[str, object]:
    disallowed_price_reasons = {
        "ASSET_NOT_ACTIVE",
        "SECURITY_TYPE_NOT_US_COMMON_STOCK",
        "EXCHANGE_NOT_APPROVED",
        "ASSET_NOT_TRADABLE",
        "SYMBOL_CHANGE_UNRESOLVED",
        "CORPORATE_ACTION_UNRESOLVED",
        "INSUFFICIENT_201_SESSION_HISTORY",
        "DAILY_BAR_UNAVAILABLE_AT_EVALUATION",
        "PRICE_BELOW_10",
        "MEDIAN_DOLLAR_VOLUME_BELOW_100M",
        "MEDIAN_SHARE_VOLUME_BELOW_1M",
        "CLOSE_NOT_ABOVE_SMA200",
        "ATR20_BELOW_1_5_PERCENT",
        "SESSION_RETURN_OUTSIDE_2_TO_15_PERCENT",
        "CLOSE_NOT_IN_TOP_QUARTER",
        "RVOL20_BELOW_2",
    }
    price_only = [
        row.symbol
        for row in rows
        if not disallowed_price_reasons.intersection(row.rejection_reasons)
    ]
    liquid = [
        row.symbol
        for row in rows
        if not {
            "ASSET_NOT_ACTIVE",
            "SECURITY_TYPE_NOT_US_COMMON_STOCK",
            "EXCHANGE_NOT_APPROVED",
            "ASSET_NOT_TRADABLE",
            "PRICE_BELOW_10",
            "MEDIAN_DOLLAR_VOLUME_BELOW_100M",
            "MEDIAN_SHARE_VOLUME_BELOW_1M",
        }.intersection(row.rejection_reasons)
    ]
    seed = int(hashlib.sha256(session.checksum.encode("ascii")).hexdigest()[:16], 16)
    primary_symbols = {candidate.symbol for candidate in candidates}
    random_pool = sorted(symbol for symbol in liquid if symbol not in primary_symbols)
    random_symbol = (
        None if not random_pool else random_pool[seed % len(random_pool)]
    )
    sector_matches: dict[str, str | None] = {}
    rows_by_symbol = {row.symbol: row for row in rows}
    for candidate in candidates:
        candidate_sector = rows_by_symbol[candidate.symbol].sector
        matches = sorted(
            row.symbol
            for row in rows
            if row.symbol not in primary_symbols
            and row.symbol in liquid
            and candidate_sector is not None
            and row.sector == candidate_sector
        )
        sector_matches[candidate.symbol] = matches[0] if matches else None
    return {
        "price_only_arm": price_only[:MAXIMUM_CANDIDATES],
        "matched_random_liquid_stock": random_symbol,
        "sector_matched_hold": sector_matches,
        "no_trade": True,
    }


def _catalyst_sha(value: CatalystEvidence) -> str:
    return hashlib.sha256(canonical_json(value).encode("utf-8")).hexdigest()


def _sha(value: object) -> bool:
    return (
        isinstance(value, str)
        and len(value) == 64
        and all(character in "0123456789abcdef" for character in value)
    )


__all__ = [
    "AUTHORITY",
    "CatalystEvidence",
    "DailyObservation",
    "DenominatorRow",
    "EodCatalystSwingError",
    "EodResearchResult",
    "RankedCandidate",
    "STRATEGY_ID",
    "StockSessionEvidence",
    "advancement_gate",
    "counterfactual_entry",
    "counterfactual_exit",
    "evaluate_session",
    "macro_exclusion_shadow_comparison",
    "next_official_session",
    "research_due",
]
