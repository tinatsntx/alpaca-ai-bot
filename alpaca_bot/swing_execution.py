"""Registered SWING_V1 paper execution through the existing durable executor.

This module owns no credentials and constructs no broker.  ``cli.py`` supplies
the SG022-approved paper broker factory after this coordinator has proved the
shared ledger, official regular session, dedicated account, and fixed strategy
and risk inputs.
"""

from __future__ import annotations

from datetime import date, datetime, timedelta
from decimal import Decimal
from typing import Callable, Mapping, Protocol

from .broker import PaperBroker
from .config import PAPER_TRADING_HOST, RuntimeConfig
from .domain import (
    AccountSnapshot,
    AssetSnapshot,
    BrokerClock,
    BrokerOrder,
    OrderPurpose,
    OrderSide,
    OrderState,
    RiskProfileName,
    RuntimeMode,
    TradeCandidate,
    PositionSnapshot,
    stable_digest,
    utc_now,
)
from .execution import OrderExecutor
from .reconciliation import Reconciler
from .safety import PaperArmToken, PaperSafetyGuard, RiskContext
from .storage import CoreStore, SQLiteLease, StoredIntent
from .swing_ownership import (
    SwingOwnershipError,
    non_swing_position_quantities,
    swing_marked_exposure_by_symbol,
    swing_owned_positions_by_run,
)
from .swing_risk import (
    SwingAccountState,
    SwingRiskPolicy,
    size_swing_entry,
)
from .swing_shadow import SwingDailyBarReader
from .swing_strategy import (
    REGISTERED_SWING_UNIVERSE,
    SWING_STRATEGY_ID,
    SWING_STRATEGY_VERSION,
    SwingAction,
    SwingConfig,
    SwingSignal,
    evaluate_swing_signal,
)


SWING_EXECUTION_SCHEMA = "registered_swing_paper_execution_v1"
SWING_MODEL_ID = "SWING_V1"
SWING_RUN_VERSION = "v1"
_PENDING_STATES = frozenset(
    {
        OrderState.PERSISTED,
        OrderState.SUBMITTING,
        OrderState.SUBMIT_UNKNOWN,
        OrderState.SUBMITTED,
        OrderState.ACCEPTED,
        OrderState.NEW,
        OrderState.PARTIALLY_FILLED,
        OrderState.CANCEL_PENDING,
        OrderState.REPLACE_PENDING,
        OrderState.REPLACED,
        OrderState.SUSPENDED,
    }
)


class SwingExecutionError(RuntimeError):
    """The swing paper lane failed closed before unsafe mutation."""


class SwingReadClient(Protocol):
    @property
    def trading_host(self) -> str: ...

    def get_account(self) -> AccountSnapshot: ...

    def get_clock(self) -> BrokerClock: ...

    def get_asset(self, symbol: str) -> AssetSnapshot: ...

    def get_order_by_client_order_id(
        self, client_order_id: str
    ) -> BrokerOrder | None: ...

    def list_open_orders(self) -> tuple[BrokerOrder, ...]: ...

    def list_positions(self) -> tuple[PositionSnapshot, ...]: ...


class SwingQuote(Protocol):
    symbol: str
    event_id: str
    event_at: datetime
    available_at: datetime
    bid: Decimal
    ask: Decimal


class SwingQuoteReader(Protocol):
    def latest_quote(self, symbol: str, *, feed: str) -> SwingQuote: ...


BrokerFactory = Callable[
    [PaperSafetyGuard, SQLiteLease, PaperArmToken],
    PaperBroker,
]


def swing_run_id(symbol: str) -> str:
    return f"swing_{symbol.lower()}_{SWING_RUN_VERSION}"


def _current_entry(
    store: CoreStore, run_id: str, symbol: str
) -> StoredIntent:
    entries = [
        stored
        for stored in store.list_intents(run_id=run_id)
        if stored.intent.symbol == symbol
        and stored.intent.purpose is OrderPurpose.ENTRY
        and store.recorded_fill_quantity(stored.intent.client_order_id) > 0
    ]
    if not entries:
        raise SwingExecutionError("swing position lacks an attributable entry")
    return max(entries, key=lambda item: item.intent.created_at_utc)


def _entry_session_date(stored: StoredIntent) -> date:
    prefix = "swingbar_"
    values = [
        item.removeprefix(prefix)
        for item in stored.candidate.source_event_ids
        if item.startswith(prefix)
    ]
    if len(values) != 1:
        raise SwingExecutionError("swing entry session lineage is unavailable")
    try:
        return date.fromisoformat(values[0])
    except ValueError:
        raise SwingExecutionError("swing entry session lineage is invalid") from None


def _pending_for_symbol(
    store: CoreStore, run_id: str, symbol: str
) -> bool:
    return any(
        stored.intent.symbol == symbol and stored.state in _PENDING_STATES
        for stored in store.list_intents(run_id=run_id)
    )


def _candidate(
    *,
    signal: SwingSignal,
    run_id: str,
    now_utc: datetime,
    quote_event_id: str,
    quantity: Decimal,
    purpose: OrderPurpose,
) -> TradeCandidate:
    side = OrderSide.BUY if purpose is OrderPurpose.ENTRY else OrderSide.SELL
    material = {
        "strategy": SWING_STRATEGY_ID,
        "version": SWING_STRATEGY_VERSION,
        "run_id": run_id,
        "symbol": signal.symbol,
        "session": signal.evaluated_session_date.isoformat(),
        "purpose": purpose.value,
        "reasons": signal.reason_codes,
    }
    suffix = stable_digest(material, 24)
    return TradeCandidate(
        stable_id=f"swing_candidate_{suffix}",
        strategy_id=SWING_STRATEGY_ID,
        strategy_version=SWING_STRATEGY_VERSION,
        symbol=signal.symbol,
        side=side,
        observed_at_utc=now_utc,
        available_at_utc=now_utc,
        run_id=run_id,
        correlation_id=f"swing_corr_{suffix}",
        source_event_ids=(
            f"swingbar_{signal.evaluated_session_date.isoformat()}",
            quote_event_id,
        ),
        reason_codes=tuple(signal.reason_codes),
        stop_price=signal.stop_price,
        base_quantity=quantity,
        model_id=SWING_MODEL_ID,
        purpose=purpose,
        source="swing_strategy",
    )


def _context(
    *,
    config: RuntimeConfig,
    run_id: str,
    token: PaperArmToken,
    now_utc: datetime,
    account: AccountSnapshot,
    asset: AssetSnapshot,
    quote: SwingQuote,
    lease: SQLiteLease,
    reconciliation_ok: bool,
    current_gross: Decimal,
    current_positions: int,
    submissions_today: int,
    round_trips_today: int,
    daily_loss: Decimal,
    owned_quantity: Decimal,
) -> RiskContext:
    return RiskContext(
        run_id=run_id,
        account_id=account.account_id,
        now_utc=now_utc,
        run_deadline_at_utc=token.expires_at_utc,
        mode=RuntimeMode.PAPER_ARMED,
        profile=RiskProfileName.SWING,
        trading_host=PAPER_TRADING_HOST,
        feed="iex",
        lease_held=lease.acquired,
        market_open=True,
        regular_hours=True,
        asset_tradable=asset.tradable,
        asset_fractionable=asset.fractionable,
        asset_class=asset.asset_class,
        asset_status=asset.status,
        asset_is_etf=asset.is_etf,
        asset_is_leveraged=asset.is_leveraged,
        quote_bid=quote.bid,
        quote_ask=quote.ask,
        quote_observed_at_utc=quote.event_at,
        reconciliation_ok=reconciliation_ok,
        data_gap_free=True,
        duplicate_free=True,
        ownership_conflict_free=True,
        startup_flat=True,
        no_unexplained_orders=True,
        dedicated_account=True,
        account_status=account.status,
        kill_switch_active=False,
        pending_exit=False,
        current_gross_notional=current_gross,
        current_positions=current_positions,
        submissions_today=submissions_today,
        round_trips_today=round_trips_today,
        daily_loss=daily_loss,
        buying_power=account.buying_power,
        cash_available=account.cash,
        owned_quantity=owned_quantity,
        model_hash_approved=True,
        configuration_hash_approved=True,
        configuration_hash=config.configuration_hash,
        allow_size_reduction=False,
    )


def _swing_open_risk(
    store: CoreStore,
    owned_by_run: Mapping[tuple[str, str], Decimal],
    *,
    observed_at_utc: datetime,
) -> Decimal:
    total = Decimal("0")
    for (run_id, symbol), quantity in owned_by_run.items():
        entry = _current_entry(store, run_id, symbol)
        if entry.candidate.stop_price is None:
            raise SwingExecutionError("swing entry lacks a protective stop")
        metrics = store.ledger_risk_metrics(
            run_id=run_id,
            symbol=symbol,
            now_utc=observed_at_utc,
            observed_future_tolerance=timedelta(seconds=5),
        )
        cost = Decimal(metrics["owned_cost_notional"])
        if cost <= 0:
            raise SwingExecutionError("swing position cost basis is unavailable")
        total += quantity * max(
            Decimal("0"),
            cost / quantity - entry.candidate.stop_price,
        )
    return total


def run_swing_paper_session(
    *,
    store: CoreStore,
    lease: SQLiteLease,
    read_client: SwingReadClient,
    daily_reader: SwingDailyBarReader,
    quote_reader: SwingQuoteReader,
    broker_factory: BrokerFactory,
    observed_at_utc: datetime,
    official_regular_session_open: bool,
    clock: Callable[[], datetime] = utc_now,
) -> dict[str, object]:
    """Evaluate and execute the fixed universe once during one regular session."""

    if read_client.trading_host != PAPER_TRADING_HOST:
        raise SwingExecutionError("swing lane is not bound to the paper endpoint")
    if not official_regular_session_open:
        raise SwingExecutionError("swing entries and exits require regular hours")
    if not lease.acquire():
        raise SwingExecutionError("the single paper writer lease is busy")
    tokens: list[tuple[PaperSafetyGuard, PaperArmToken]] = []
    orders_submitted = 0
    decisions: list[dict[str, object]] = []
    try:
        account = read_client.get_account()
        broker_clock = read_client.get_clock()
        if (
            not broker_clock.is_open
            or account.status.upper() != "ACTIVE"
            or account.trading_blocked
            or account.account_blocked is True
        ):
            raise SwingExecutionError("paper account is not entry/exit eligible")
        binding = store.get_account_binding()
        if (
            binding is None
            or not binding.dedicated
            or binding.account_id != account.account_id
        ):
            raise SwingExecutionError("dedicated paper account binding is required")
        startup = Reconciler(store=store, broker=read_client).startup_reconcile(
            run_id="swing_session_v1",
            expected_account_id=binding.account_id,
            dedicated_account=True,
        )
        if not startup.ok or startup.open_order_count != 0 or store.is_frozen:
            raise SwingExecutionError("shared ownership reconciliation did not pass")
        broker_positions = read_client.list_positions()
        try:
            non_swing = non_swing_position_quantities(
                store=store,
                broker_positions=broker_positions,  # type: ignore[arg-type]
            )
            marked = swing_marked_exposure_by_symbol(
                store=store,
                broker_positions=broker_positions,  # type: ignore[arg-type]
            )
        except SwingOwnershipError as exc:
            raise SwingExecutionError(
                "shared paper positions cannot be attributed safely"
            ) from exc
        if non_swing:
            raise SwingExecutionError(
                "swing lane will not overlap an active day-lane position"
            )
        batches = {
            symbol: daily_reader.fetch_completed_daily_bars(
                symbol,
                observed_at_utc=observed_at_utc,
            )
            for symbol in sorted(REGISTERED_SWING_UNIVERSE)
        }
        if any(not batch.bars for batch in batches.values()):
            raise SwingExecutionError("completed daily history is unavailable")
        owned_by_run = dict(swing_owned_positions_by_run(store))
        position_count = len(owned_by_run)
        gross = sum(marked.values(), Decimal("0"))
        open_risk = _swing_open_risk(
            store,
            owned_by_run,
            observed_at_utc=observed_at_utc,
        )
        planned_cash = account.cash * Decimal("0.90")
        policy = SwingRiskPolicy()
        signals: dict[str, SwingSignal] = {}
        for symbol, batch in batches.items():
            run_id = swing_run_id(symbol)
            quantity = owned_by_run.get((run_id, symbol), Decimal("0"))
            entry = _current_entry(store, run_id, symbol) if quantity else None
            signals[symbol] = evaluate_swing_signal(
                batch.bars,
                config=SwingConfig(),
                position_open=quantity > 0,
                entry_session_date=(
                    None if entry is None else _entry_session_date(entry)
                ),
                entry_stop_price=(
                    None if entry is None else entry.candidate.stop_price
                ),
            )

        # Risk-reducing exits always precede any new entry plan.
        ordered = sorted(
            signals,
            key=lambda symbol: (
                signals[symbol].action is not SwingAction.EXIT_LONG,
                symbol,
            ),
        )
        for symbol in ordered:
            signal = signals[symbol]
            run_id = swing_run_id(symbol)
            owned = owned_by_run.get((run_id, symbol), Decimal("0"))
            if _pending_for_symbol(store, run_id, symbol):
                decisions.append(
                    {
                        "symbol": symbol,
                        "action": "NO_TRADE",
                        "reason_codes": ["pending_owned_order"],
                        "run_id": run_id,
                    }
                )
                continue
            if signal.action not in {
                SwingAction.ENTER_LONG,
                SwingAction.EXIT_LONG,
            }:
                decisions.append(
                    {
                        "symbol": symbol,
                        "action": signal.action.value,
                        "reason_codes": list(signal.reason_codes),
                        "run_id": run_id,
                    }
                )
                continue
            if signal.action is SwingAction.EXIT_LONG and owned <= 0:
                raise SwingExecutionError("exit signal lacks proven swing ownership")
            quote = quote_reader.latest_quote(symbol, feed="iex")
            now = max(clock(), quote.available_at, quote.event_at)
            if now - quote.event_at > timedelta(seconds=5):
                raise SwingExecutionError("swing decision quote is stale")
            asset = read_client.get_asset(symbol)
            config = RuntimeConfig(
                mode=RuntimeMode.PAPER_ARMED,
                profile=RiskProfileName.SWING,
                trading_host=PAPER_TRADING_HOST,
                feed="iex",
                allowlisted_symbols=(symbol,),
                expected_account_id=binding.account_id,
                dedicated_account=True,
                arm_ttl=timedelta(minutes=15),
                max_quote_age=timedelta(seconds=5),
                max_order_fraction_of_cash=Decimal("0.90"),
            )
            guard = PaperSafetyGuard(
                config,
                store,
                process_nonce=f"swing_process_{stable_digest((run_id, now), 20)}",
                clock=clock,
            )
            token = guard.arm_tokens.issue(
                config,
                run_id=run_id,
                observed_account_id=binding.account_id,
                lease=lease,
                startup_reconciled=startup.ok,
                startup_flat=not non_swing,
                no_unexplained_orders=startup.open_order_count == 0,
            )
            tokens.append((guard, token))
            broker = broker_factory(guard, lease, token)
            executor = OrderExecutor(
                store=store,
                broker=broker,
                lease=lease,
                risk_engine=guard.risk,
                clock=clock,
            )
            executor.attach_reconciler(
                Reconciler(
                    store=store,
                    broker=broker,
                    state_machine=executor.state_machine,
                )
            )
            metrics = store.ledger_risk_metrics(
                run_id=run_id,
                symbol=symbol,
                now_utc=now,
                observed_future_tolerance=timedelta(seconds=5),
            )
            if signal.action is SwingAction.ENTER_LONG:
                size = size_swing_entry(
                    policy=policy,
                    state=SwingAccountState(
                        equity=account.equity,
                        swing_gross_exposure=gross,
                        swing_open_risk=open_risk,
                        swing_position_count=position_count,
                        cash_available=planned_cash,
                    ),
                    entry_price=quote.ask,
                    stop_price=signal.stop_price or Decimal("0"),
                )
                if not size.approved:
                    decisions.append(
                        {
                            "symbol": symbol,
                            "action": "NO_TRADE",
                            "reason_codes": list(size.reason_codes),
                            "run_id": run_id,
                        }
                    )
                    continue
                quantity = size.quantity
                purpose = OrderPurpose.ENTRY
            else:
                quantity = owned
                purpose = OrderPurpose.EXIT
            candidate = _candidate(
                signal=signal,
                run_id=run_id,
                now_utc=now,
                quote_event_id=quote.event_id,
                quantity=quantity,
                purpose=purpose,
            )
            context = _context(
                config=config,
                run_id=run_id,
                token=token,
                now_utc=now,
                account=account,
                asset=asset,
                quote=quote,
                lease=lease,
                reconciliation_ok=startup.ok,
                current_gross=gross,
                current_positions=position_count,
                submissions_today=store.submissions_today(now_utc=now),
                round_trips_today=int(metrics["round_trips_today"]),
                daily_loss=Decimal(metrics["daily_loss"]),
                owned_quantity=owned,
            )
            if purpose is OrderPurpose.EXIT:
                submission = executor.close_owned_quantity(
                    candidate,
                    context,
                    token,
                )
            else:
                decision, intent = executor.approve_and_persist(
                    candidate,
                    context,
                    token,
                )
                if intent is None:
                    decisions.append(
                        {
                            "symbol": symbol,
                            "action": "NO_TRADE",
                            "reason_codes": list(decision.reason_codes),
                            "run_id": run_id,
                        }
                    )
                    continue
                submission = executor.submit_intent(
                    intent.intent_id,
                    dispatch_context=context,
                    arm_token=token,
                )
                gross += quantity * quote.ask
                open_risk += quantity * (
                    quote.ask - (signal.stop_price or quote.ask)
                )
                planned_cash -= quantity * quote.ask
                position_count += 1
            orders_submitted += 1
            decisions.append(
                {
                    "symbol": symbol,
                    "action": signal.action.value,
                    "reason_codes": list(signal.reason_codes),
                    "run_id": run_id,
                    "intent_id": submission.stored.intent.intent_id,
                    "client_order_id": submission.stored.intent.client_order_id,
                    "state": submission.stored.state.value,
                    "quantity": quantity,
                }
            )
        material: dict[str, object] = {
            "schema_version": SWING_EXECUTION_SCHEMA,
            "status": "SWING_SESSION_COMPLETE",
            "observed_at_utc": observed_at_utc,
            "session_date": broker_clock.timestamp_utc.date().isoformat(),
            "strategy_id": SWING_STRATEGY_ID,
            "strategy_version": SWING_STRATEGY_VERSION,
            "risk_policy_id": policy.policy_id,
            "risk_policy_sha256": policy.policy_sha256,
            "paper_host": PAPER_TRADING_HOST,
            "long_only": True,
            "regular_hours_only": True,
            "overnight_holding_enabled": True,
            "time_in_force": "day",
            "live_money_execution": "FORBIDDEN",
            "orders_submitted": orders_submitted,
            "decisions": decisions,
            "secret_values_included": False,
        }
        material["receipt_sha256"] = stable_digest(material, 64)
        return material
    finally:
        for guard, token in tokens:
            guard.arm_tokens.revoke(token)
        lease.release()


__all__ = [
    "SWING_EXECUTION_SCHEMA",
    "SwingExecutionError",
    "run_swing_paper_session",
    "swing_run_id",
]
