"""Account binding, bounded arming, and independent fail-closed risk gates."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta
from decimal import Decimal, ROUND_DOWN
from enum import Enum
import hmac
import secrets
from typing import Callable

from .config import (
    AccountBinding,
    ConfigurationError,
    MAX_ARM_TTL,
    RuntimeConfig,
    get_risk_profile,
    validate_paper_host,
)
from .domain import (
    OrderPurpose,
    OrderSide,
    RiskDecision,
    RiskProfileName,
    RuntimeMode,
    TradeCandidate,
    finite_decimal,
    require_identifier,
    require_utc,
    stable_digest,
    utc_now,
)
from .storage import CoreStore, SQLiteLease


_PROCESS_NONCE = "process_" + secrets.token_hex(16)
AUTONOMOUS_SESSION_RENEWAL_WINDOW = timedelta(minutes=5)


class SafetyError(RuntimeError):
    pass


class EnrollmentError(SafetyError):
    pass


class RestartRequired(EnrollmentError):
    pass


class ArmError(SafetyError):
    pass


class RiskReason(str, Enum):
    APPROVED = "risk_approved"
    APPROVED_REDUCED = "risk_approved_reduced"
    CORE_FROZEN = "core_frozen"
    MODE_NOT_ARMED = "mode_not_armed"
    PROFILE_MISMATCH = "profile_mismatch"
    PAPER_HOST_MISMATCH = "paper_host_mismatch"
    ACCOUNT_UNBOUND = "account_unbound"
    ACCOUNT_MISMATCH = "account_mismatch"
    ACCOUNT_NOT_ACTIVE = "account_not_active"
    DEDICATED_ACCOUNT_REQUIRED = "dedicated_account_required"
    STARTUP_STATE_AMBIGUOUS = "startup_state_ambiguous"
    LEASE_NOT_HELD = "lease_not_held"
    ARM_TOKEN_INVALID = "arm_token_invalid"
    RUN_TTL_EXPIRED = "run_ttl_expired"
    MARKET_CLOSED = "market_closed"
    OUTSIDE_REGULAR_HOURS = "outside_regular_hours"
    CANDIDATE_NOT_AVAILABLE = "candidate_not_available"
    SYMBOL_NOT_ALLOWED = "symbol_not_allowed"
    ASSET_CLASS_NOT_ALLOWED = "asset_class_not_allowed"
    ASSET_NOT_ETF = "asset_not_etf"
    LEVERAGED_ASSET = "leveraged_asset"
    ASSET_NOT_ACTIVE = "asset_not_active"
    ASSET_NOT_TRADABLE = "asset_not_tradable"
    ASSET_NOT_FRACTIONABLE = "asset_not_fractionable"
    FEED_NOT_ALLOWED = "feed_not_allowed"
    QUOTE_MISSING = "quote_missing"
    QUOTE_INVALID = "quote_invalid"
    QUOTE_STALE = "quote_stale"
    SPREAD_TOO_WIDE = "spread_too_wide"
    DATA_GAP = "data_gap"
    RECONCILIATION_REQUIRED = "reconciliation_required"
    DUPLICATE_INTENT = "duplicate_intent"
    OWNERSHIP_CONFLICT = "ownership_conflict"
    KILL_SWITCH_ACTIVE = "kill_switch_active"
    PENDING_EXIT = "pending_exit"
    SIZE_MISSING = "size_missing"
    SIZE_INVALID = "size_invalid"
    LONG_ONLY = "long_only"
    EXIT_NOT_OWNER_SCOPED = "exit_not_owner_scoped"
    ORDER_NOTIONAL_LIMIT = "order_notional_limit"
    GROSS_NOTIONAL_LIMIT = "gross_notional_limit"
    CASH_LIMIT = "cash_limit"
    POSITION_LIMIT = "position_limit"
    SUBMISSION_LIMIT = "submission_limit"
    ROUND_TRIP_LIMIT = "round_trip_limit"
    DAILY_LOSS_LIMIT = "daily_loss_limit"
    MODEL_OR_CONFIG_UNAPPROVED = "model_or_config_unapproved"


@dataclass(frozen=True, slots=True)
class PaperArmToken:
    """Opaque arm capability.  Its representation never exposes the value."""

    value: str = field(repr=False)
    run_id: str
    account_hash: str
    profile: RiskProfileName
    issued_at_utc: datetime
    expires_at_utc: datetime

    def __post_init__(self) -> None:
        if not isinstance(self.value, str) or len(self.value) < 32:
            raise ValueError("arm token must be an opaque high-entropy value")
        object.__setattr__(self, "run_id", require_identifier(self.run_id, "run_id"))
        object.__setattr__(
            self, "account_hash", require_identifier(self.account_hash, "account_hash")
        )
        object.__setattr__(self, "profile", RiskProfileName(self.profile))
        issued = require_utc(self.issued_at_utc, "issued_at_utc")
        expires = require_utc(self.expires_at_utc, "expires_at_utc")
        if expires <= issued or expires - issued > MAX_ARM_TTL:
            raise ValueError("arm token lifetime is outside the V4 bound")
        object.__setattr__(self, "issued_at_utc", issued)
        object.__setattr__(self, "expires_at_utc", expires)

    def __str__(self) -> str:
        return "[REDACTED ARM TOKEN]"


class AccountEnrollmentManager:
    """Persist a read-only account binding and enforce post-enrollment restart."""

    def __init__(self, store: CoreStore, *, process_nonce: str | None = None) -> None:
        self.store = store
        self.process_nonce = require_identifier(
            process_nonce or _PROCESS_NONCE, "process_nonce"
        )
        self._enrolled_in_this_process = False

    @property
    def restart_required(self) -> bool:
        return self._enrolled_in_this_process

    def enroll_read_only(
        self,
        *,
        observed_account_id: str,
        trading_host: str,
        mode: RuntimeMode,
        dedicated: bool,
        observed_at_utc: datetime | None = None,
    ) -> AccountBinding:
        if RuntimeMode(mode) is not RuntimeMode.CONNECTIVITY:
            raise EnrollmentError("account enrollment is connectivity-only")
        validate_paper_host(trading_host)
        binding = self.store.enroll_account(
            observed_account_id,
            dedicated=dedicated,
            enrollment_process_nonce=self.process_nonce,
            enrolled_at_utc=observed_at_utc or utc_now(),
        )
        self._enrolled_in_this_process = True
        self.store.append_audit(
            "paper_account_enrolled",
            None,
            {
                "account_hash": binding.account_hash,
                "account_suffix": binding.safe_suffix,
                "dedicated": binding.dedicated,
                "restart_required": True,
            },
            occurred_at_utc=binding.enrolled_at_utc,
        )
        return binding

    def require_binding(
        self,
        account_id: str,
        *,
        dedicated_required: bool = False,
    ) -> AccountBinding:
        if self._enrolled_in_this_process:
            raise RestartRequired("restart is required after paper-account enrollment")
        binding = self.store.get_account_binding()
        if binding is None:
            raise EnrollmentError("no paper account has been enrolled")
        if hmac.compare_digest(binding.enrollment_process_nonce, self.process_nonce):
            raise RestartRequired("restart is required after paper-account enrollment")
        if not hmac.compare_digest(binding.account_id, account_id):
            raise EnrollmentError("observed paper account does not match the enrolled binding")
        if dedicated_required and not binding.dedicated:
            raise EnrollmentError("this run requires a dedicated paper account")
        return binding


class ArmTokenService:
    def __init__(
        self,
        store: CoreStore,
        enrollment: AccountEnrollmentManager,
        *,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self.store = store
        self.enrollment = enrollment
        self.clock = clock

    def issue(
        self,
        config: RuntimeConfig,
        *,
        run_id: str,
        observed_account_id: str,
        lease: SQLiteLease,
        startup_reconciled: bool,
        startup_flat: bool,
        no_unexplained_orders: bool,
    ) -> PaperArmToken:
        if config.mode is not RuntimeMode.PAPER_ARMED:
            raise ArmError("only paper_armed mode can receive an arm token")
        validate_paper_host(config.trading_host)
        if config.expected_account_id is None or not hmac.compare_digest(
            config.expected_account_id, observed_account_id
        ):
            raise ArmError("runtime account binding does not match the observed paper account")
        binding = self.enrollment.require_binding(
            observed_account_id,
            dedicated_required=config.profile
            in {
                RiskProfileName.CANARY,
                RiskProfileName.BOUNDED_CHAMPION,
                RiskProfileName.SWING,
            },
        )
        lease.require_held()
        if self.store.is_frozen:
            raise ArmError("execution is frozen")
        if not startup_reconciled or not no_unexplained_orders:
            raise ArmError("startup reconciliation and ownership checks must pass")
        if config.profile not in {
            RiskProfileName.SMOKE,
            RiskProfileName.SWING,
        } and not startup_flat:
            raise ArmError("normal paper execution requires a flat dedicated account")
        now = require_utc(self.clock(), "clock")
        expires = now + config.arm_ttl
        raw_token = secrets.token_urlsafe(32)
        token = PaperArmToken(
            value=raw_token,
            run_id=run_id,
            account_hash=binding.account_hash,
            profile=config.profile,
            issued_at_utc=now,
            expires_at_utc=expires,
        )
        self.store.store_arm_token(
            raw_token,
            run_id=run_id,
            account_hash=binding.account_hash,
            profile=config.profile.value,
            issued_at_utc=now,
            expires_at_utc=expires,
        )
        self.store.append_audit(
            "paper_arm_issued",
            run_id,
            {
                "account_hash": binding.account_hash,
                "profile": config.profile.value,
                "expires_at_utc": expires,
                # Never include raw_token here.
            },
            occurred_at_utc=now,
        )
        return token

    def renew_autonomous_session(
        self,
        current_token: PaperArmToken,
        config: RuntimeConfig,
        *,
        run_id: str,
        observed_account_id: str,
        lease: SQLiteLease,
        startup_reconciled: bool,
        no_unexplained_orders: bool,
        owned_exposure_verified: bool,
        official_session_open: bool,
        official_session_close_utc: datetime,
    ) -> PaperArmToken:
        """Rotate a near-expiry canary token inside one verified RTH session.

        Manual and plumbing-validation arms keep the existing maximum TTL and
        flat-start rule.  This separate path only renews an already valid
        CANARY capability for the same run/account/profile while the sole
        writer lease and exact owner reconciliation remain current.
        """

        if config.mode is not RuntimeMode.PAPER_ARMED:
            raise ArmError("autonomous renewal requires paper_armed mode")
        if config.profile is not RiskProfileName.CANARY:
            raise ArmError("autonomous renewal is limited to the initial canary profile")
        validate_paper_host(config.trading_host)
        if config.expected_account_id is None or not hmac.compare_digest(
            config.expected_account_id, observed_account_id
        ):
            raise ArmError("autonomous renewal account binding differs")
        binding = self.enrollment.require_binding(
            observed_account_id,
            dedicated_required=True,
        )
        lease.require_held()
        if self.store.is_frozen:
            raise ArmError("execution is frozen")
        if (
            not startup_reconciled
            or not no_unexplained_orders
            or not owned_exposure_verified
        ):
            raise ArmError("autonomous renewal requires exact owned reconciliation")
        if not official_session_open:
            raise ArmError("autonomous renewal requires the official regular session")
        now = require_utc(self.clock(), "clock")
        session_close = require_utc(
            official_session_close_utc, "official_session_close_utc"
        )
        if now >= session_close:
            raise ArmError("autonomous renewal cannot cross official session close")
        if (
            current_token.run_id != run_id
            or current_token.profile is not config.profile
            or current_token.account_hash != binding.account_hash
            or not self.validate(
                current_token,
                run_id=run_id,
                account_id=observed_account_id,
                profile=config.profile,
                now_utc=now,
            )
        ):
            raise ArmError("current autonomous session capability is invalid")
        remaining = current_token.expires_at_utc - now
        if remaining > AUTONOMOUS_SESSION_RENEWAL_WINDOW:
            raise ArmError("autonomous renewal is not yet due")
        expires = min(now + min(config.arm_ttl, MAX_ARM_TTL), session_close)
        if expires <= now:
            raise ArmError("autonomous renewal has no remaining session window")
        raw_token = secrets.token_urlsafe(32)
        token = PaperArmToken(
            value=raw_token,
            run_id=run_id,
            account_hash=binding.account_hash,
            profile=config.profile,
            issued_at_utc=now,
            expires_at_utc=expires,
        )
        self.store.rotate_arm_token(
            current_token.value,
            raw_token,
            run_id=run_id,
            account_hash=binding.account_hash,
            profile=config.profile.value,
            rotated_at_utc=now,
            expires_at_utc=expires,
            official_session_close_utc=session_close,
        )
        return token

    def validate(
        self,
        token: PaperArmToken | str | None,
        *,
        run_id: str,
        account_id: str,
        profile: RiskProfileName,
        now_utc: datetime | None = None,
    ) -> bool:
        raw = token.value if isinstance(token, PaperArmToken) else token
        if not isinstance(raw, str) or not raw:
            return False
        record = self.store.get_arm_token_record(raw)
        if record is None or record["revoked_at_utc"] is not None:
            return False
        now = require_utc(now_utc or self.clock(), "now_utc")
        expected_account_hash = stable_digest(account_id, 12)
        return (
            record["run_id"] == run_id
            and record["account_hash"] == expected_account_hash
            and record["profile"] == RiskProfileName(profile).value
            and record["issued_at_utc"] <= now < record["expires_at_utc"]
        )

    def revoke(self, token: PaperArmToken | str) -> bool:
        raw = token.value if isinstance(token, PaperArmToken) else token
        return self.store.revoke_arm_token(raw, revoked_at_utc=self.clock())


@dataclass(frozen=True, slots=True)
class RiskContext:
    """A complete point-in-time gate snapshot.

    Defaults are intentionally unsafe so omitted facts reject rather than pass.
    """

    run_id: str
    account_id: str = field(repr=False)
    now_utc: datetime
    run_deadline_at_utc: datetime
    mode: RuntimeMode
    profile: RiskProfileName
    trading_host: str
    feed: str
    lease_held: bool = False
    market_open: bool = False
    regular_hours: bool = False
    asset_tradable: bool = False
    asset_fractionable: bool = False
    asset_class: str = "unknown"
    asset_status: str = "unknown"
    asset_is_etf: bool = False
    asset_is_leveraged: bool = True
    quote_bid: Decimal | None = None
    quote_ask: Decimal | None = None
    quote_observed_at_utc: datetime | None = None
    reconciliation_ok: bool = False
    data_gap_free: bool = False
    duplicate_free: bool = False
    ownership_conflict_free: bool = False
    startup_flat: bool = False
    no_unexplained_orders: bool = False
    dedicated_account: bool = False
    account_status: str = "unknown"
    kill_switch_active: bool = True
    pending_exit: bool = False
    current_gross_notional: Decimal = Decimal("0")
    current_positions: int = 0
    submissions_today: int = 0
    round_trips_today: int = 0
    daily_loss: Decimal = Decimal("0")
    buying_power: Decimal = Decimal("0")
    cash_available: Decimal = Decimal("0")
    owned_quantity: Decimal = Decimal("0")
    model_hash_approved: bool = False
    configuration_hash_approved: bool = False
    configuration_hash: str | None = None
    allow_size_reduction: bool = False
    quantity_step: Decimal = Decimal("0.000001")

    def __post_init__(self) -> None:
        object.__setattr__(self, "run_id", require_identifier(self.run_id, "run_id"))
        if not isinstance(self.account_id, str) or not self.account_id.strip():
            raise ValueError("account_id cannot be blank")
        now = require_utc(self.now_utc, "now_utc")
        deadline = require_utc(self.run_deadline_at_utc, "run_deadline_at_utc")
        object.__setattr__(self, "now_utc", now)
        object.__setattr__(self, "run_deadline_at_utc", deadline)
        object.__setattr__(self, "mode", RuntimeMode(self.mode))
        object.__setattr__(self, "profile", RiskProfileName(self.profile))
        object.__setattr__(
            self, "asset_class", require_identifier(self.asset_class, "asset_class")
        )
        object.__setattr__(
            self, "asset_status", require_identifier(self.asset_status, "asset_status")
        )
        if self.configuration_hash is not None:
            object.__setattr__(
                self,
                "configuration_hash",
                require_identifier(self.configuration_hash, "configuration_hash"),
            )
        if self.quote_observed_at_utc is not None:
            object.__setattr__(
                self,
                "quote_observed_at_utc",
                require_utc(self.quote_observed_at_utc, "quote_observed_at_utc"),
            )
        for name in (
            "lease_held",
            "market_open",
            "regular_hours",
            "asset_tradable",
            "asset_fractionable",
            "asset_is_etf",
            "asset_is_leveraged",
            "reconciliation_ok",
            "data_gap_free",
            "duplicate_free",
            "ownership_conflict_free",
            "startup_flat",
            "no_unexplained_orders",
            "dedicated_account",
            "kill_switch_active",
            "pending_exit",
            "model_hash_approved",
            "configuration_hash_approved",
            "allow_size_reduction",
        ):
            if not isinstance(getattr(self, name), bool):
                raise TypeError(f"{name} must be a boolean")
        for name in (
            "current_gross_notional",
            "daily_loss",
            "buying_power",
            "cash_available",
            "owned_quantity",
        ):
            object.__setattr__(
                self,
                name,
                finite_decimal(getattr(self, name), name, nonnegative=True),
            )
        object.__setattr__(
            self,
            "quantity_step",
            finite_decimal(self.quantity_step, "quantity_step", positive=True),
        )
        for name in ("current_positions", "submissions_today", "round_trips_today"):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, int) or value < 0:
                raise ValueError(f"{name} must be a nonnegative integer")


class FixedRiskEngine:
    """Independent, immutable risk policy.  No model can override these gates."""

    def __init__(
        self,
        config: RuntimeConfig,
        store: CoreStore,
        arm_tokens: ArmTokenService,
        enrollment: AccountEnrollmentManager,
    ) -> None:
        self.config = config
        self.store = store
        self.arm_tokens = arm_tokens
        self.enrollment = enrollment

    def evaluate(
        self,
        candidate: TradeCandidate,
        context: RiskContext,
        arm_token: PaperArmToken | str | None,
        *,
        _record_audit: bool = True,
    ) -> RiskDecision:
        reasons: list[RiskReason] = []
        profile = get_risk_profile(self.config.profile)

        if self.store.is_frozen:
            reasons.append(RiskReason.CORE_FROZEN)
        if self.config.mode is not RuntimeMode.PAPER_ARMED or context.mode is not RuntimeMode.PAPER_ARMED:
            reasons.append(RiskReason.MODE_NOT_ARMED)
        if context.profile is not self.config.profile or not profile.order_capable:
            reasons.append(RiskReason.PROFILE_MISMATCH)
        try:
            validate_paper_host(context.trading_host)
            validate_paper_host(self.config.trading_host)
        except ConfigurationError:
            reasons.append(RiskReason.PAPER_HOST_MISMATCH)
        binding = self.store.get_account_binding()
        if binding is None:
            reasons.append(RiskReason.ACCOUNT_UNBOUND)
        elif (
            context.account_id != binding.account_id
            or self.config.expected_account_id != binding.account_id
        ):
            reasons.append(RiskReason.ACCOUNT_MISMATCH)
        if context.account_status.lower() != "active":
            reasons.append(RiskReason.ACCOUNT_NOT_ACTIVE)
        if self.config.profile in {
            RiskProfileName.CANARY,
            RiskProfileName.BOUNDED_CHAMPION,
            RiskProfileName.SWING,
        } and (not context.dedicated_account or binding is None or not binding.dedicated):
            reasons.append(RiskReason.DEDICATED_ACCOUNT_REQUIRED)
        if candidate.purpose is OrderPurpose.ENTRY and (
            not context.startup_flat or not context.no_unexplained_orders
        ):
            reasons.append(RiskReason.STARTUP_STATE_AMBIGUOUS)
        if not context.lease_held:
            reasons.append(RiskReason.LEASE_NOT_HELD)
        if not self.arm_tokens.validate(
            arm_token,
            run_id=context.run_id,
            account_id=context.account_id,
            profile=context.profile,
            now_utc=context.now_utc,
        ):
            reasons.append(RiskReason.ARM_TOKEN_INVALID)
        if context.now_utc >= context.run_deadline_at_utc:
            reasons.append(RiskReason.RUN_TTL_EXPIRED)
        if candidate.run_id != context.run_id:
            reasons.append(RiskReason.OWNERSHIP_CONFLICT)
        if not context.market_open:
            reasons.append(RiskReason.MARKET_CLOSED)
        if profile.regular_hours_only and not context.regular_hours:
            reasons.append(RiskReason.OUTSIDE_REGULAR_HOURS)
        if candidate.available_at_utc > context.now_utc:
            reasons.append(RiskReason.CANDIDATE_NOT_AVAILABLE)
        if candidate.symbol not in self.config.allowlisted_symbols:
            reasons.append(RiskReason.SYMBOL_NOT_ALLOWED)
        if context.asset_class != "us_equity":
            reasons.append(RiskReason.ASSET_CLASS_NOT_ALLOWED)
        if not context.asset_is_etf:
            reasons.append(RiskReason.ASSET_NOT_ETF)
        if context.asset_is_leveraged:
            reasons.append(RiskReason.LEVERAGED_ASSET)
        if context.asset_status.lower() != "active":
            reasons.append(RiskReason.ASSET_NOT_ACTIVE)
        if not context.asset_tradable:
            reasons.append(RiskReason.ASSET_NOT_TRADABLE)
        if candidate.base_notional is not None and not context.asset_fractionable:
            reasons.append(RiskReason.ASSET_NOT_FRACTIONABLE)
        if context.feed != self.config.feed or context.feed not in {"iex", "sip"}:
            reasons.append(RiskReason.FEED_NOT_ALLOWED)
        if not context.data_gap_free:
            reasons.append(RiskReason.DATA_GAP)
        if not context.reconciliation_ok:
            reasons.append(RiskReason.RECONCILIATION_REQUIRED)
        if not context.duplicate_free:
            reasons.append(RiskReason.DUPLICATE_INTENT)
        if not context.ownership_conflict_free:
            reasons.append(RiskReason.OWNERSHIP_CONFLICT)
        if context.kill_switch_active:
            reasons.append(RiskReason.KILL_SWITCH_ACTIVE)
        if context.pending_exit and candidate.purpose is OrderPurpose.ENTRY:
            reasons.append(RiskReason.PENDING_EXIT)
        if (
            candidate.model_id == "NO_TRADE"
            or not context.model_hash_approved
            or not context.configuration_hash_approved
            or context.configuration_hash != self.config.configuration_hash
        ):
            reasons.append(RiskReason.MODEL_OR_CONFIG_UNAPPROVED)

        bid: Decimal | None = None
        ask: Decimal | None = None
        if context.quote_bid is None or context.quote_ask is None:
            reasons.append(RiskReason.QUOTE_MISSING)
        else:
            try:
                bid = finite_decimal(context.quote_bid, "quote_bid", positive=True)
                ask = finite_decimal(context.quote_ask, "quote_ask", positive=True)
                if bid >= ask:
                    reasons.append(RiskReason.QUOTE_INVALID)
            except (TypeError, ValueError):
                reasons.append(RiskReason.QUOTE_INVALID)
        if context.quote_observed_at_utc is None:
            reasons.append(RiskReason.QUOTE_MISSING)
        elif (
            context.quote_observed_at_utc > context.now_utc
            or context.now_utc - context.quote_observed_at_utc > self.config.max_quote_age
        ):
            reasons.append(RiskReason.QUOTE_STALE)
        if bid is not None and ask is not None and bid < ask:
            mid = (bid + ask) / Decimal("2")
            spread_bps = ((ask - bid) / mid) * Decimal("10000")
            if spread_bps > self.config.max_spread_bps:
                reasons.append(RiskReason.SPREAD_TOO_WIDE)

        if candidate.purpose is OrderPurpose.ENTRY and (
            profile.long_only and candidate.side is not OrderSide.BUY
        ):
            reasons.append(RiskReason.LONG_ONLY)
        if candidate.purpose is OrderPurpose.EXIT:
            if (
                candidate.side is not OrderSide.SELL
                or candidate.base_quantity is None
                or candidate.base_quantity > context.owned_quantity
            ):
                reasons.append(RiskReason.EXIT_NOT_OWNER_SCOPED)

        requested_notional: Decimal | None = None
        approved_notional: Decimal | None = None
        approved_quantity: Decimal | None = None
        if candidate.base_notional is None and candidate.base_quantity is None:
            reasons.append(RiskReason.SIZE_MISSING)
        elif ask is None:
            reasons.append(RiskReason.SIZE_INVALID)
        else:
            requested_notional = (
                candidate.base_notional
                if candidate.base_notional is not None
                else candidate.base_quantity * ask
            )
            try:
                requested_notional = finite_decimal(
                    requested_notional, "requested_notional", positive=True
                )
            except (TypeError, ValueError):
                requested_notional = None
                reasons.append(RiskReason.SIZE_INVALID)

        if context.current_positions >= profile.max_positions and candidate.purpose is OrderPurpose.ENTRY:
            reasons.append(RiskReason.POSITION_LIMIT)
        if (
            context.submissions_today >= profile.max_submissions_per_day
            and candidate.purpose is OrderPurpose.ENTRY
        ):
            reasons.append(RiskReason.SUBMISSION_LIMIT)
        if context.round_trips_today >= profile.max_round_trips_per_day and candidate.purpose is OrderPurpose.ENTRY:
            reasons.append(RiskReason.ROUND_TRIP_LIMIT)
        if (
            context.daily_loss >= profile.max_daily_loss
            and candidate.purpose is OrderPurpose.ENTRY
        ):
            reasons.append(RiskReason.DAILY_LOSS_LIMIT)

        if requested_notional is not None:
            # Entry caps must never fragment an exact-owner risk-reducing exit.
            # Ownership and quantity checks remain mandatory above.
            order_cap = (
                profile.max_order_notional
                if candidate.purpose is OrderPurpose.ENTRY
                else requested_notional
            )
            gross_remaining = (
                profile.max_gross_notional - context.current_gross_notional
                if candidate.purpose is OrderPurpose.ENTRY
                else requested_notional
            )
            # V4 never substitutes margin buying power for cash.  A positive
            # buying-power field with zero settled cash therefore yields a
            # zero entry cap and is rejected below.
            cash_cap = (
                min(
                    context.cash_available,
                    context.cash_available * self.config.max_order_fraction_of_cash,
                )
                if candidate.purpose is OrderPurpose.ENTRY
                else requested_notional
            )
            allowed_notional = min(order_cap, gross_remaining, cash_cap)
            if requested_notional > order_cap:
                reasons.append(RiskReason.ORDER_NOTIONAL_LIMIT)
            if requested_notional > gross_remaining:
                reasons.append(RiskReason.GROSS_NOTIONAL_LIMIT)
            if requested_notional > cash_cap:
                reasons.append(RiskReason.CASH_LIMIT)

            size_reasons = {
                RiskReason.ORDER_NOTIONAL_LIMIT,
                RiskReason.GROSS_NOTIONAL_LIMIT,
                RiskReason.CASH_LIMIT,
            }
            only_reducible = bool(reasons) and set(reasons).issubset(size_reasons)
            if (
                context.allow_size_reduction
                and allowed_notional > 0
                and (not reasons or only_reducible)
            ):
                reasons = [reason for reason in reasons if reason not in size_reasons]
                if candidate.base_notional is not None:
                    approved_notional = min(candidate.base_notional, allowed_notional)
                else:
                    raw_quantity = allowed_notional / ask
                    approved_quantity = raw_quantity.quantize(
                        context.quantity_step, rounding=ROUND_DOWN
                    )
                    if approved_quantity <= 0:
                        reasons.append(RiskReason.SIZE_INVALID)
                if approved_notional != candidate.base_notional or (
                    approved_quantity is not None
                    and approved_quantity != candidate.base_quantity
                ):
                    approval_reason = RiskReason.APPROVED_REDUCED
                else:
                    approval_reason = RiskReason.APPROVED
            elif not reasons:
                approved_notional = candidate.base_notional
                approved_quantity = candidate.base_quantity
                approval_reason = RiskReason.APPROVED
            else:
                approval_reason = RiskReason.APPROVED
        else:
            approval_reason = RiskReason.APPROVED

        approved = not reasons
        reason_values = (
            (approval_reason.value,)
            if approved
            else tuple(dict.fromkeys(reason.value for reason in reasons))
        )
        decision_id = "risk_" + stable_digest(
            {
                "candidate_id": candidate.stable_id,
                "profile": context.profile.value,
                "policy_hash": profile.policy_hash,
                "approved": approved,
                "reasons": reason_values,
                "approved_notional": approved_notional if approved else None,
                "approved_quantity": approved_quantity if approved else None,
                "at": context.now_utc,
            },
            24,
        )
        decision = RiskDecision(
            decision_id=decision_id,
            candidate_id=candidate.stable_id,
            approved=approved,
            reason_codes=reason_values,
            profile=context.profile,
            policy_hash=profile.policy_hash,
            decided_at_utc=context.now_utc,
            approved_notional=approved_notional if approved else None,
            approved_quantity=approved_quantity if approved else None,
        )
        if _record_audit:
            self.store.append_audit(
                "risk_decision",
                context.run_id,
                {
                    "decision_id": decision.decision_id,
                    "candidate_id": candidate.stable_id,
                    "approved": decision.approved,
                    "reason_codes": decision.reason_codes,
                    "profile": decision.profile.value,
                },
                occurred_at_utc=context.now_utc,
            )
        return decision

    def percentage_execution_invariant_reasons(
        self,
        candidate: TradeCandidate,
        context: RiskContext,
        arm_token: PaperArmToken | str | None,
    ) -> tuple[str, ...]:
        """Reuse every legacy gate except the superseded absolute sizing gates.

        A separately persisted V8 decision owns quantity, portfolio heat,
        daily-loss, buying-power, and exposure calculations.  This method
        deliberately retains endpoint, account, capability, time, market,
        data, ownership, and model/config gates from the validated executor.
        """

        decision = self.evaluate(
            candidate,
            context,
            arm_token,
            _record_audit=False,
        )
        superseded = {
            RiskReason.APPROVED.value,
            RiskReason.APPROVED_REDUCED.value,
            RiskReason.SIZE_MISSING.value,
            RiskReason.SIZE_INVALID.value,
            RiskReason.POSITION_LIMIT.value,
            RiskReason.SUBMISSION_LIMIT.value,
            RiskReason.ROUND_TRIP_LIMIT.value,
            RiskReason.DAILY_LOSS_LIMIT.value,
            RiskReason.ORDER_NOTIONAL_LIMIT.value,
            RiskReason.GROSS_NOTIONAL_LIMIT.value,
            RiskReason.CASH_LIMIT.value,
        }
        reasons = tuple(
            reason for reason in decision.reason_codes if reason not in superseded
        )
        if (
            candidate.base_quantity is not None
            and not context.asset_fractionable
            and candidate.base_quantity
            != candidate.base_quantity.to_integral_value()
        ):
            reasons = (*reasons, RiskReason.ASSET_NOT_FRACTIONABLE.value)
        return tuple(dict.fromkeys(reasons))


class PaperSafetyGuard:
    """Convenience facade used by composition roots and tests."""

    def __init__(
        self,
        config: RuntimeConfig,
        store: CoreStore,
        *,
        clock: Callable[[], datetime] = utc_now,
        process_nonce: str | None = None,
    ) -> None:
        self.config = config
        self.store = store
        self.enrollment = AccountEnrollmentManager(store, process_nonce=process_nonce)
        self.arm_tokens = ArmTokenService(store, self.enrollment, clock=clock)
        self.risk = FixedRiskEngine(config, store, self.arm_tokens, self.enrollment)

    def validate_transport_host(self, host: str) -> None:
        validate_paper_host(host)
        if host != self.config.trading_host:
            raise ConfigurationError("broker host differs from immutable runtime host")
