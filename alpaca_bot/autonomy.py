"""Durable paper-only autonomy policy and state machine.

This module is a control plane in front of the validated executor.  It has no
broker dependency and cannot submit, cancel, replace, or close an order.  Its
only job is to persist the one-time bootstrap receipt and admit automatic
state transitions when fixed, machine-verifiable gates are present.
"""

from __future__ import annotations

import hashlib
import json
import re
import sqlite3
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from enum import Enum
from pathlib import Path
from typing import Callable, Iterator, Mapping

from .percent_equity_risk import paper_canary_policy, paper_standard_policy


UTC = timezone.utc
STRATEGY_ID = "ORB_30M_EXPIRY_5M_V1"
BOOTSTRAP_ACKNOWLEDGEMENT = (
    "ENABLE_AUTONOMOUS_ALPACA_PAPER_ORDERS_WITHIN_FIXED_LIMITS"
)
PAPER_HOST = "https://paper-api.alpaca.markets"
LIVE_MONEY_AUTHORITY = "STRUCTURALLY_FORBIDDEN"
STRATEGY_EDGE_CLAIM = "NONE"
GITHUB_RUNTIME_AUTHORITY = "NONE"

# The V8 amendment makes fixed-dollar sizing invalid for ordinary strategy
# orders.  The legacy dollar envelope below is retained only for the isolated
# owner-scoped broker-plumbing lifecycle and compatibility tests around that
# validated path.  Strategy authority is separately bound to the exact
# PAPER_CANARY fixed-fractional policy.
INITIAL_CANARY_PROFILE_ID = "PAPER_CANARY_V8_FIXED_FRACTIONAL_STOP_RISK"
PRODUCTION_PAPER_RISK_PROFILE: Mapping[str, object] = {
    "profile_id": "DAY_ORB_V1",
    "effective_stage": "PAPER_CANARY",
    "sizing_basis": "FIXED_FRACTIONAL_STOP_RISK",
    "risk_denominator": "RISK_EQUITY_ACCOUNT_EQUITY_NOT_BUYING_POWER",
    "risk_per_trade_pct": Decimal("0.0010"),
    "max_position_notional_pct": Decimal("0.02"),
    "max_total_gross_exposure_pct": Decimal("0.02"),
    "max_total_open_risk_pct": Decimal("0.0010"),
    "hard_daily_loss_pct": Decimal("0.0025"),
    "max_concurrent_positions": 1,
    "buying_power_reserve_factor": Decimal("0.90"),
    "leverage_cap": Decimal("1.0"),
    "cluster_id": "US_EQUITY_INDEX",
    "cluster_symbols": ("SPY", "QQQ", "IWM", "DIA"),
    "shorting": False,
    "extended_hours": False,
    "overnight_holding": False,
    "exact_values_status": "HUMAN_PRE_REGISTERED_V8",
    "order_authority": "CONDITIONAL_CURRENT_RISK_SNAPSHOT_AND_DECISION",
}

BROKER_LIFECYCLE_VALIDATION_LIMITS: Mapping[str, object] = {
    "maximum_order_notional": Decimal("25"),
    "maximum_gross_exposure": Decimal("25"),
    "maximum_concurrent_positions": 1,
    "maximum_completed_round_trips_per_session": 1,
    "maximum_daily_paper_loss": Decimal("5"),
    "regular_session_only": True,
    "long_only": True,
    "shorting": False,
    "leverage": False,
    "extended_hours": False,
    "options": False,
    "crypto": False,
}
# Backward-compatible name used only inside the already-validated fixed-dollar
# adapter tests.  New runtime status and strategy composition must use the V8
# risk policy above and must never present this as production sizing.
AUTONOMOUS_CANARY_LIMITS = BROKER_LIFECYCLE_VALIDATION_LIMITS


class AutonomyError(RuntimeError):
    """The durable autonomy policy rejected an unsafe or invalid operation."""


_EXECUTION_FENCE_MAX_EVENTS = 8192
_EXECUTION_FENCE_MAX_EVENT_BYTES = 16 * 1024
_EXECUTION_FENCE_MAX_EVENT_BYTES_TOTAL = 8 * 1024 * 1024


class AutonomyState(str, Enum):
    BOOTSTRAP_REQUIRED = "BOOTSTRAP_REQUIRED"
    READ_ONLY_PREFLIGHT = "READ_ONLY_PREFLIGHT"
    PAPER_LIFECYCLE_VALIDATION = "PAPER_LIFECYCLE_VALIDATION"
    DETERMINISTIC_CANARY_READY = "DETERMINISTIC_CANARY_READY"
    DETERMINISTIC_CANARY_ACTIVE = "DETERMINISTIC_CANARY_ACTIVE"
    ADAPTIVE_SHADOW_ACTIVE = "ADAPTIVE_SHADOW_ACTIVE"
    ADAPTIVE_CANARY_ACTIVE = "ADAPTIVE_CANARY_ACTIVE"
    BOUNDED_ADAPTIVE_CHAMPION = "BOUNDED_ADAPTIVE_CHAMPION"
    NO_NEW_ENTRIES = "NO_NEW_ENTRIES"
    RECONCILE = "RECONCILE"
    OWNER_SCOPED_CANCEL_OR_EXIT_WHEN_REQUIRED = (
        "OWNER_SCOPED_CANCEL_OR_EXIT_WHEN_REQUIRED"
    )
    SAFE_DISABLED_STATE = "SAFE_DISABLED_STATE"


_NORMAL_SEQUENCE = (
    AutonomyState.BOOTSTRAP_REQUIRED,
    AutonomyState.READ_ONLY_PREFLIGHT,
    AutonomyState.PAPER_LIFECYCLE_VALIDATION,
    AutonomyState.DETERMINISTIC_CANARY_READY,
    AutonomyState.DETERMINISTIC_CANARY_ACTIVE,
    AutonomyState.ADAPTIVE_SHADOW_ACTIVE,
    AutonomyState.ADAPTIVE_CANARY_ACTIVE,
    AutonomyState.BOUNDED_ADAPTIVE_CHAMPION,
)

_FAILURE_SEQUENCE = (
    AutonomyState.NO_NEW_ENTRIES,
    AutonomyState.RECONCILE,
    AutonomyState.OWNER_SCOPED_CANCEL_OR_EXIT_WHEN_REQUIRED,
    AutonomyState.SAFE_DISABLED_STATE,
)

# The watchdog re-proves the host contract every five minutes.  One missed
# cadence is tolerated for scheduling jitter; a proof older than this fixed
# six-minute window can never authorize a new entry.
RUNTIME_ENTRY_AUTHORITY_TTL = timedelta(minutes=6)

_REQUIRED_GATES: Mapping[tuple[AutonomyState, AutonomyState], frozenset[str]] = {
    (
        AutonomyState.BOOTSTRAP_REQUIRED,
        AutonomyState.READ_ONLY_PREFLIGHT,
    ): frozenset(
        {
            "bootstrap_receipt_valid",
            "credential_rotation_confirmed",
            "private_credentials_present",
            "platform_automation_enabled",
            "paper_host_exact",
            "live_endpoint_absent",
        }
    ),
    (
        AutonomyState.READ_ONLY_PREFLIGHT,
        AutonomyState.PAPER_LIFECYCLE_VALIDATION,
    ): frozenset(
        {
            "read_only_preflight_passed",
            "account_binding_verified",
            "official_session_calendar_loaded",
            "data_streams_healthy",
            "reconciliation_clean",
            "broker_positions_flat",
            "open_orders_zero",
            "unresolved_intents_zero",
        }
    ),
    (
        AutonomyState.PAPER_LIFECYCLE_VALIDATION,
        AutonomyState.DETERMINISTIC_CANARY_READY,
    ): frozenset(
        {
            "paper_lifecycle_validated",
            "durable_intent_proved",
            "paper_host_verified",
            "broker_acknowledgement_proved",
            "owner_scoped_cancel_proved",
            "fill_and_partial_fill_handling_proved",
            "owned_entry_exit_proved",
            "flat_confirmed",
            "restart_reconciliation_passed",
            "zero_unowned_mutations",
        }
    ),
    (
        AutonomyState.DETERMINISTIC_CANARY_READY,
        AutonomyState.DETERMINISTIC_CANARY_ACTIVE,
    ): frozenset(
        {
            "official_regular_session_open",
            "data_fresh",
            "state_integrity_verified",
            "reconciliation_clean",
            "executor_lease_held",
            "risk_policy_exact",
            "daily_loss_within_limit",
            "round_trip_limit_available",
            "gross_exposure_within_limit",
        }
    ),
    (
        AutonomyState.DETERMINISTIC_CANARY_ACTIVE,
        AutonomyState.ADAPTIVE_SHADOW_ACTIVE,
    ): frozenset(
        {
            "deterministic_canary_active",
            "shadow_pipeline_ready",
            "immutable_decision_capture_ready",
            "broker_neutral_shadow_verified",
        }
    ),
    (
        AutonomyState.ADAPTIVE_SHADOW_ACTIVE,
        AutonomyState.ADAPTIVE_CANARY_ACTIVE,
    ): frozenset(
        {
            "offline_qualification_passed",
            "live_shadow_qualification_passed",
            "lineage_verified",
            "calibration_passed",
            "stability_passed",
            "execution_cost_stress_passed",
            "drawdown_passed",
            "no_mandatory_gate_failures",
        }
    ),
    (
        AutonomyState.ADAPTIVE_CANARY_ACTIVE,
        AutonomyState.BOUNDED_ADAPTIVE_CHAMPION,
    ): frozenset(
        {
            "tiny_paper_canary_qualified",
            "lineage_verified",
            "drift_passed",
            "calibration_passed",
            "stability_passed",
            "execution_cost_stress_passed",
            "drawdown_passed",
            "ownership_clean",
            "reconciliation_clean",
            "no_mandatory_gate_failures",
        }
    ),
    (
        AutonomyState.NO_NEW_ENTRIES,
        AutonomyState.RECONCILE,
    ): frozenset({"new_entries_disabled", "reconciliation_started"}),
    (
        AutonomyState.RECONCILE,
        AutonomyState.OWNER_SCOPED_CANCEL_OR_EXIT_WHEN_REQUIRED,
    ): frozenset(
        {
            "broker_state_observed",
            "local_state_observed",
            "ownership_classified",
            "account_wide_cleanup_forbidden",
        }
    ),
    (
        AutonomyState.OWNER_SCOPED_CANCEL_OR_EXIT_WHEN_REQUIRED,
        AutonomyState.SAFE_DISABLED_STATE,
    ): frozenset(
        {
            "owned_orders_terminal_or_absent",
            "owned_positions_flat_or_quarantined",
            "zero_unowned_mutations",
            "executor_lease_released",
        }
    ),
    (
        AutonomyState.SAFE_DISABLED_STATE,
        AutonomyState.READ_ONLY_PREFLIGHT,
    ): frozenset(
        {
            "bootstrap_receipt_valid",
            "fault_cleared",
            "state_integrity_verified",
            "paper_host_exact",
            "live_endpoint_absent",
            "executor_lease_available",
        }
    ),
}

_REASON = re.compile(r"^[A-Z][A-Z0-9_]{2,95}$")
_FORBIDDEN_EVIDENCE_KEYS = ("secret", "password", "api_key", "token", "private_key")


def _jsonable(value: object) -> object:
    if isinstance(value, Decimal):
        return format(value, "f")
    if isinstance(value, datetime):
        if value.tzinfo is None:
            raise AutonomyError("evidence timestamps must be timezone-aware")
        return value.astimezone(UTC).isoformat()
    if isinstance(value, Mapping):
        return {str(key): _jsonable(item) for key, item in value.items()}
    if isinstance(value, (tuple, list)):
        return [_jsonable(item) for item in value]
    if value is None or isinstance(value, (str, int, bool)):
        return value
    raise AutonomyError("machine evidence contains an unsupported value")


def _canonical(value: object) -> str:
    return json.dumps(
        _jsonable(value), sort_keys=True, separators=(",", ":"), ensure_ascii=True
    )


def _sha256(value: object) -> str:
    return hashlib.sha256(_canonical(value).encode("utf-8")).hexdigest()


PAPER_CANARY_RISK_POLICY_HASH = paper_canary_policy().policy_sha256


def active_production_paper_risk_profile(
    *,
    active_risk_stage: str,
    risk_policy_sha256: str,
) -> dict[str, object]:
    """Return the exact registered limits for the current session stage.

    ``PRODUCTION_PAPER_RISK_PROFILE`` remains the explicitly named initial
    Canary profile used by bootstrap and historical compatibility surfaces.
    Runtime/session evidence must use this helper so a promoted Standard
    session never pairs a Standard stage/hash with Canary percentages.
    """

    registered = {
        policy.stage.value: policy
        for policy in (paper_canary_policy(), paper_standard_policy())
    }
    selected = registered.get(active_risk_stage)
    if selected is None or selected.policy_sha256 != risk_policy_sha256:
        raise AutonomyError(
            "active production risk stage and policy hash are not registered"
        )
    current_profile_id = (
        INITIAL_CANARY_PROFILE_ID
        if selected.stage.value == "PAPER_CANARY"
        else "PAPER_STANDARD_V8_FIXED_FRACTIONAL_STOP_RISK"
    )
    return {
        **PRODUCTION_PAPER_RISK_PROFILE,
        "initial_stage": "PAPER_CANARY",
        "current_stage": selected.stage.value,
        "effective_stage": selected.stage.value,
        "initial_execution_profile_id": INITIAL_CANARY_PROFILE_ID,
        "current_risk_profile_id": current_profile_id,
        "risk_per_trade_pct": selected.risk_per_trade_pct,
        "max_position_notional_pct": selected.max_position_notional_pct,
        "max_total_gross_exposure_pct": selected.max_total_gross_exposure_pct,
        "max_total_open_risk_pct": selected.max_total_open_risk_pct,
        "max_cluster_notional_pct": selected.max_cluster_notional_pct,
        "max_cluster_open_risk_pct": selected.max_cluster_open_risk_pct,
        "soft_daily_loss_pct": selected.soft_daily_loss_pct,
        "hard_daily_loss_pct": selected.hard_daily_loss_pct,
        "max_concurrent_positions": selected.max_concurrent_positions,
        "buying_power_reserve_factor": selected.buying_power_reserve_factor,
        "leverage_cap": selected.leverage_cap,
        "risk_policy_sha256": selected.policy_sha256,
    }


POLICY_HASH = _sha256(
    {
        "strategy_id": STRATEGY_ID,
        "paper_host": PAPER_HOST,
        "broker_lifecycle_validation_limits": BROKER_LIFECYCLE_VALIDATION_LIMITS,
        "production_paper_risk_profile": PRODUCTION_PAPER_RISK_PROFILE,
        "paper_canary_risk_policy_sha256": PAPER_CANARY_RISK_POLICY_HASH,
        "normal_sequence": [state.value for state in _NORMAL_SEQUENCE],
        "failure_sequence": [state.value for state in _FAILURE_SEQUENCE],
        "required_gates": {
            f"{source.value}->{target.value}": sorted(gates)
            for (source, target), gates in _REQUIRED_GATES.items()
        },
        "live_money_authority": LIVE_MONEY_AUTHORITY,
        "strategy_edge_claim": STRATEGY_EDGE_CLAIM,
    }
)


@dataclass(frozen=True, slots=True)
class BootstrapReceipt:
    receipt_id: str
    acknowledged_at_utc: datetime
    policy_hash: str
    registration_origin: str = "PRODUCT_BOOTSTRAP_POLICY"
    authority: str = "HUMAN_ONE_TIME_BOOTSTRAP"


@dataclass(frozen=True, slots=True)
class AutonomyStatus:
    state: AutonomyState
    revision: int
    bootstrap_complete: bool
    policy_hash: str
    last_transition_at_utc: datetime
    last_reason_code: str
    deterministic_execution_policy: str
    adaptive_model_authority: str
    strategy_edge_claim: str
    paper_order_authority: str
    live_money_authority: str

    def as_dict(self) -> dict[str, object]:
        deterministic_active = self.state in {
            AutonomyState.DETERMINISTIC_CANARY_ACTIVE,
            AutonomyState.ADAPTIVE_SHADOW_ACTIVE,
            AutonomyState.ADAPTIVE_CANARY_ACTIVE,
            AutonomyState.BOUNDED_ADAPTIVE_CHAMPION,
        }
        adaptive_shadow_active = self.state in {
            AutonomyState.ADAPTIVE_SHADOW_ACTIVE,
            AutonomyState.ADAPTIVE_CANARY_ACTIVE,
            AutonomyState.BOUNDED_ADAPTIVE_CHAMPION,
        }
        return {
            "state": self.state.value,
            "revision": self.revision,
            "bootstrap_complete": self.bootstrap_complete,
            "policy_hash": self.policy_hash,
            "last_transition_at_utc": self.last_transition_at_utc.isoformat(),
            "last_reason_code": self.last_reason_code,
            "strategy_specification": "FROZEN_V1",
            "deterministic_execution_policy": self.deterministic_execution_policy,
            "deterministic_canary": (
                "ACTIVE_AUTONOMOUS_PAPER"
                if deterministic_active
                else (
                    "READY"
                    if self.state is AutonomyState.DETERMINISTIC_CANARY_READY
                    else "NOT_ACTIVE"
                )
            ),
            "adaptive_shadow": "ACTIVE" if adaptive_shadow_active else "NOT_ACTIVE",
            "adaptive_model_authority": self.adaptive_model_authority,
            # Authority and identity are separate.  SHADOW_ONLY describes what
            # adaptive artifacts may do; it is not the selected champion.
            "adaptive_champion": "NO_TRADE",
            "strategy_edge_claim": self.strategy_edge_claim,
            "paper_order_authority": self.paper_order_authority,
            "live_money_authority": self.live_money_authority,
            "limits": dict(PRODUCTION_PAPER_RISK_PROFILE),
            "risk_policy_sha256": PAPER_CANARY_RISK_POLICY_HASH,
            "broker_lifecycle_validation_limits": dict(
                BROKER_LIFECYCLE_VALIDATION_LIMITS
            ),
        }


class AutonomyController:
    """SQLite-backed, hash-chained autonomy state controller."""

    def __init__(
        self,
        database: Path,
        *,
        now: Callable[[], datetime] | None = None,
    ) -> None:
        self.database = Path(database)
        self.database.parent.mkdir(parents=True, exist_ok=True)
        self._now = now or (lambda: datetime.now(UTC))
        self._migrate()

    def _connect(self) -> sqlite3.Connection:
        connection = sqlite3.connect(self.database, timeout=5.0, isolation_level=None)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA journal_mode=WAL")
        connection.execute("PRAGMA foreign_keys=ON")
        return connection

    def _connect_execution_fence(self) -> sqlite3.Connection:
        connection = sqlite3.connect(
            self.database,
            timeout=0.25,
            isolation_level=None,
        )
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA busy_timeout=250")
        connection.execute("PRAGMA foreign_keys=ON")
        return connection

    @contextmanager
    def _connection(self) -> Iterator[sqlite3.Connection]:
        connection = self._connect()
        try:
            yield connection
        finally:
            connection.close()

    def _now_utc(self) -> datetime:
        value = self._now()
        if value.tzinfo is None:
            raise AutonomyError("autonomy clock must be timezone-aware")
        return value.astimezone(UTC)

    def _migrate(self) -> None:
        with self._connection() as connection:
            connection.executescript(
                """
                CREATE TABLE IF NOT EXISTS autonomy_state_v1 (
                    singleton INTEGER PRIMARY KEY CHECK(singleton = 1),
                    state TEXT NOT NULL,
                    revision INTEGER NOT NULL,
                    policy_hash TEXT NOT NULL,
                    updated_at_utc TEXT NOT NULL,
                    last_reason_code TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS autonomy_bootstrap_v1 (
                    singleton INTEGER PRIMARY KEY CHECK(singleton = 1),
                    receipt_id TEXT NOT NULL UNIQUE,
                    receipt_json TEXT NOT NULL,
                    receipt_sha256 TEXT NOT NULL,
                    acknowledged_at_utc TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS autonomy_events_v1 (
                    sequence INTEGER PRIMARY KEY AUTOINCREMENT,
                    prior_hash TEXT NOT NULL,
                    event_hash TEXT NOT NULL UNIQUE,
                    event_json TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS autonomy_runtime_entry_authority_v1 (
                    singleton INTEGER PRIMARY KEY CHECK(singleton = 1),
                    verified INTEGER NOT NULL CHECK(verified IN (0,1)),
                    reason_code TEXT NOT NULL,
                    updated_at_utc TEXT NOT NULL
                );
                """
            )
            connection.execute("BEGIN IMMEDIATE")
            try:
                rows = connection.execute(
                    "SELECT singleton,state,revision,policy_hash,updated_at_utc,last_reason_code "
                    "FROM autonomy_state_v1 ORDER BY singleton"
                ).fetchall()
                if not rows:
                    now = self._now_utc()
                    connection.execute(
                        "INSERT INTO autonomy_state_v1 VALUES(1, ?, 0, ?, ?, ?)",
                        (
                            AutonomyState.BOOTSTRAP_REQUIRED.value,
                            POLICY_HASH,
                            now.isoformat(),
                            "INITIALIZED_FAIL_CLOSED",
                        ),
                    )
                    self._append_event(
                        connection,
                        {
                            "event_type": "autonomy_initialized",
                            "state": AutonomyState.BOOTSTRAP_REQUIRED.value,
                            "policy_hash": POLICY_HASH,
                            "at_utc": now,
                        },
                    )
                elif len(rows) != 1 or int(rows[0]["singleton"]) != 1:
                    raise AutonomyError("autonomy policy state is unavailable or mismatched")
                elif str(rows[0]["policy_hash"]) != POLICY_HASH:
                    self._migrate_pristine_fail_closed_policy(connection, rows[0])
                connection.execute(
                    "INSERT OR IGNORE INTO autonomy_runtime_entry_authority_v1 "
                    "VALUES(1,1,'LEGACY_RUNTIME_AUTHORITY_COMPATIBLE',?)",
                    (self._now_utc().isoformat(),),
                )
                connection.execute("COMMIT")
            except Exception:
                if connection.in_transaction:
                    connection.execute("ROLLBACK")
                raise

    def _migrate_pristine_fail_closed_policy(
        self,
        connection: sqlite3.Connection,
        state_row: sqlite3.Row,
    ) -> None:
        """Rebind only an unused initialization ledger to the current policy.

        A policy update must never inherit bootstrap approval or order authority
        from an older policy.  The sole automatic migration is therefore an
        untouched, zero-revision, fail-closed initialization.  The original
        event remains in place and a second content-addressed event records the
        exact old-to-new binding.
        """

        prior_policy_hash = str(state_row["policy_hash"])
        receipt_count = int(
            connection.execute("SELECT COUNT(*) FROM autonomy_bootstrap_v1").fetchone()[0]
        )
        events = connection.execute(
            "SELECT sequence,prior_hash,event_hash,event_json "
            "FROM autonomy_events_v1 ORDER BY sequence"
        ).fetchall()
        pristine = (
            str(state_row["state"]) == AutonomyState.BOOTSTRAP_REQUIRED.value
            and int(state_row["revision"]) == 0
            and str(state_row["last_reason_code"]) == "INITIALIZED_FAIL_CLOSED"
            and re.fullmatch(r"[0-9a-f]{64}", prior_policy_hash) is not None
            and prior_policy_hash != POLICY_HASH
            and receipt_count == 0
            and len(events) == 1
        )
        document: object = None
        encoded = ""
        if pristine:
            encoded = str(events[0]["event_json"])
            try:
                document = json.loads(encoded)
            except (json.JSONDecodeError, TypeError):
                pristine = False
        expected_keys = {
            "prior_hash",
            "event_type",
            "state",
            "policy_hash",
            "at_utc",
        }
        zero_hash = "0" * 64
        if pristine and isinstance(document, Mapping):
            initialized_at = str(state_row["updated_at_utc"])
            try:
                parsed_at = datetime.fromisoformat(initialized_at)
                canonical_at = parsed_at.astimezone(UTC).isoformat()
            except (TypeError, ValueError):
                canonical_at = ""
            pristine = (
                int(events[0]["sequence"]) == 1
                and str(events[0]["prior_hash"]) == zero_hash
                and set(document) == expected_keys
                and document.get("prior_hash") == zero_hash
                and document.get("event_type") == "autonomy_initialized"
                and document.get("state") == AutonomyState.BOOTSTRAP_REQUIRED.value
                and document.get("policy_hash") == prior_policy_hash
                and document.get("at_utc") == initialized_at
                and canonical_at == initialized_at
                and encoded == _canonical(document)
                and str(events[0]["event_hash"]) == _sha256(document)
            )
        else:
            pristine = False
        if not pristine:
            raise AutonomyError(
                "stale autonomy policy is not a pristine fail-closed initialization"
            )

        migrated_at = self._now_utc()
        updated = connection.execute(
            "UPDATE autonomy_state_v1 SET policy_hash=? "
            "WHERE singleton=1 AND policy_hash=?",
            (POLICY_HASH, prior_policy_hash),
        )
        if updated.rowcount != 1:
            raise AutonomyError("stale autonomy policy changed during migration")
        self._append_event(
            connection,
            {
                "event_type": "autonomy_policy_migrated_fail_closed",
                "state": AutonomyState.BOOTSTRAP_REQUIRED.value,
                "revision": 0,
                "prior_policy_hash": prior_policy_hash,
                "policy_hash": POLICY_HASH,
                "reason_code": "PRISTINE_FAIL_CLOSED_POLICY_MIGRATION",
                "at_utc": migrated_at,
            },
        )

    def _append_event(
        self, connection: sqlite3.Connection, event: Mapping[str, object]
    ) -> str:
        prior_metadata = connection.execute(
            "SELECT typeof(event_hash) AS hash_type,"
            "LENGTH(CAST(event_hash AS BLOB)) AS hash_bytes "
            "FROM autonomy_events_v1 ORDER BY sequence DESC LIMIT 1"
        ).fetchone()
        if prior_metadata is None:
            prior_hash = "0" * 64
        else:
            if (
                str(prior_metadata["hash_type"]) != "text"
                or prior_metadata["hash_bytes"] != 64
            ):
                raise AutonomyError("autonomy event-chain head is invalid")
            prior = connection.execute(
                "SELECT event_hash FROM autonomy_events_v1 "
                "ORDER BY sequence DESC LIMIT 1"
            ).fetchone()
            if (
                prior is None
                or not isinstance(prior["event_hash"], str)
                or re.fullmatch(r"[0-9a-f]{64}", prior["event_hash"]) is None
            ):
                raise AutonomyError("autonomy event-chain head is invalid")
            prior_hash = prior["event_hash"]
        material = {"prior_hash": prior_hash, **dict(event)}
        encoded = _canonical(material)
        event_hash = hashlib.sha256(encoded.encode("utf-8")).hexdigest()
        connection.execute(
            "INSERT INTO autonomy_events_v1(prior_hash,event_hash,event_json) VALUES(?,?,?)",
            (prior_hash, event_hash, encoded),
        )
        return event_hash

    @staticmethod
    def _validated_facts(facts: Mapping[str, object]) -> dict[str, object]:
        if not isinstance(facts, Mapping) or not facts:
            raise AutonomyError("machine evidence facts are required")
        normalized: dict[str, object] = {}
        for raw_key, raw_value in facts.items():
            key = str(raw_key).strip()
            lowered = key.lower()
            if not key or any(marker in lowered for marker in _FORBIDDEN_EVIDENCE_KEYS):
                raise AutonomyError("secret-bearing evidence keys are forbidden")
            normalized[key] = _jsonable(raw_value)
        return normalized

    def acknowledge_bootstrap(
        self,
        *,
        exact_acknowledgement: str,
        credential_rotation_confirmed: bool,
        private_credentials_present: bool,
        platform_automation_enabled: bool,
    ) -> BootstrapReceipt:
        """Persist the sole human enablement; never infer or synthesize it."""

        if exact_acknowledgement != BOOTSTRAP_ACKNOWLEDGEMENT:
            raise AutonomyError("exact one-time paper autonomy acknowledgement is required")
        if not all(
            value is True
            for value in (
                credential_rotation_confirmed,
                private_credentials_present,
                platform_automation_enabled,
            )
        ):
            raise AutonomyError("every one-time bootstrap prerequisite must be explicit")
        acknowledged_at = self._now_utc()
        receipt_material = {
            "acknowledged_at_utc": acknowledged_at,
            "acknowledgement": exact_acknowledgement,
            "credential_rotation_confirmed": True,
            "private_credentials_present": True,
            "platform_automation_enabled": True,
            "paper_host": PAPER_HOST,
            "live_money_authority": LIVE_MONEY_AUTHORITY,
            "policy_hash": POLICY_HASH,
            "registration_origin": "PRODUCT_BOOTSTRAP_POLICY",
        }
        receipt_hash = _sha256(receipt_material)
        receipt_id = "bootstrap_" + receipt_hash[:24]
        receipt_json = _canonical(receipt_material)
        with self._connection() as connection:
            connection.execute("BEGIN IMMEDIATE")
            prior = connection.execute(
                "SELECT receipt_id,receipt_json,acknowledged_at_utc FROM autonomy_bootstrap_v1 WHERE singleton=1"
            ).fetchone()
            if prior is not None:
                prior_doc = json.loads(str(prior["receipt_json"]))
                if (
                    prior_doc.get("policy_hash") != POLICY_HASH
                    or prior_doc.get("acknowledgement") != BOOTSTRAP_ACKNOWLEDGEMENT
                ):
                    connection.execute("ROLLBACK")
                    raise AutonomyError("existing bootstrap receipt conflicts with policy")
                connection.execute("COMMIT")
                return BootstrapReceipt(
                    receipt_id=str(prior["receipt_id"]),
                    acknowledged_at_utc=datetime.fromisoformat(
                        str(prior["acknowledged_at_utc"])
                    ),
                    policy_hash=POLICY_HASH,
                )
            connection.execute(
                "INSERT INTO autonomy_bootstrap_v1 VALUES(1,?,?,?,?)",
                (receipt_id, receipt_json, receipt_hash, acknowledged_at.isoformat()),
            )
            self._append_event(
                connection,
                {
                    "event_type": "one_time_bootstrap_acknowledged",
                    "receipt_id": receipt_id,
                    "receipt_sha256": receipt_hash,
                    "policy_hash": POLICY_HASH,
                    "at_utc": acknowledged_at,
                },
            )
            connection.execute("COMMIT")
        return BootstrapReceipt(receipt_id, acknowledged_at, POLICY_HASH)

    def _bootstrap_valid(self, connection: sqlite3.Connection) -> bool:
        metadata = connection.execute(
            "SELECT typeof(receipt_id) AS id_type,"
            "typeof(receipt_json) AS json_type,"
            "typeof(receipt_sha256) AS hash_type,"
            "LENGTH(CAST(receipt_id AS BLOB)) AS id_bytes,"
            "LENGTH(CAST(receipt_json AS BLOB)) AS receipt_bytes,"
            "LENGTH(CAST(receipt_sha256 AS BLOB)) AS hash_bytes "
            "FROM autonomy_bootstrap_v1 WHERE singleton=1"
        ).fetchone()
        if metadata is None or (
            str(metadata["id_type"]) != "text"
            or str(metadata["json_type"]) != "text"
            or str(metadata["hash_type"]) != "text"
            or not all(
                isinstance(metadata[name], int)
                for name in ("id_bytes", "receipt_bytes", "hash_bytes")
            )
            or metadata["id_bytes"] != 34
            or metadata["hash_bytes"] != 64
            or metadata["receipt_bytes"] > _EXECUTION_FENCE_MAX_EVENT_BYTES
        ):
            return False
        row = connection.execute(
            "SELECT receipt_id,receipt_json,receipt_sha256 "
            "FROM autonomy_bootstrap_v1 WHERE singleton=1"
        ).fetchone()
        if row is None or any(
            not isinstance(row[name], str)
            for name in ("receipt_id", "receipt_json", "receipt_sha256")
        ):
            return False
        try:
            document = json.loads(row["receipt_json"])
        except (json.JSONDecodeError, TypeError):
            return False
        return (
            isinstance(document, Mapping)
            and re.fullmatch(r"bootstrap_[0-9a-f]{24}", row["receipt_id"])
            is not None
            and re.fullmatch(r"[0-9a-f]{64}", row["receipt_sha256"])
            is not None
            and row["receipt_id"] == "bootstrap_" + row["receipt_sha256"][:24]
            and _sha256(document) == row["receipt_sha256"]
            and document.get("policy_hash") == POLICY_HASH
            and document.get("acknowledgement") == BOOTSTRAP_ACKNOWLEDGEMENT
            and document.get("paper_host") == PAPER_HOST
            and document.get("live_money_authority") == LIVE_MONEY_AUTHORITY
            and document.get("credential_rotation_confirmed") is True
            and document.get("private_credentials_present") is True
            and document.get("platform_automation_enabled") is True
        )

    def transition(
        self,
        target: AutonomyState | str,
        *,
        facts: Mapping[str, object],
        reason_code: str,
    ) -> AutonomyStatus:
        target = AutonomyState(target)
        if not _REASON.fullmatch(reason_code):
            raise AutonomyError("reason_code must be a bounded uppercase identifier")
        normalized = self._validated_facts(facts)
        with self._connection() as connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute(
                "SELECT state,revision,policy_hash FROM autonomy_state_v1 WHERE singleton=1"
            ).fetchone()
            if row is None or str(row["policy_hash"]) != POLICY_HASH:
                connection.execute("ROLLBACK")
                raise AutonomyError("autonomy policy state is unavailable or mismatched")
            source = AutonomyState(str(row["state"]))
            required = _REQUIRED_GATES.get((source, target))
            if required is None:
                connection.execute("ROLLBACK")
                raise AutonomyError(f"transition {source.value}->{target.value} is forbidden")
            if (
                source in {AutonomyState.BOOTSTRAP_REQUIRED, AutonomyState.SAFE_DISABLED_STATE}
                and target is AutonomyState.READ_ONLY_PREFLIGHT
                and not self._bootstrap_valid(connection)
            ):
                connection.execute("ROLLBACK")
                raise AutonomyError("a valid one-time bootstrap receipt is required")
            failed = sorted(name for name in required if normalized.get(name) is not True)
            if failed:
                connection.execute("ROLLBACK")
                raise AutonomyError("machine gates failed: " + ",".join(failed))
            now = self._now_utc()
            revision = int(row["revision"]) + 1
            evidence_hash = _sha256(
                {
                    "source": source.value,
                    "target": target.value,
                    "reason_code": reason_code,
                    "facts": normalized,
                    "policy_hash": POLICY_HASH,
                }
            )
            connection.execute(
                "UPDATE autonomy_state_v1 SET state=?,revision=?,updated_at_utc=?,last_reason_code=? WHERE singleton=1",
                (target.value, revision, now.isoformat(), reason_code),
            )
            self._append_event(
                connection,
                {
                    "event_type": "machine_gate_transition",
                    "source": source.value,
                    "target": target.value,
                    "reason_code": reason_code,
                    "evidence_sha256": evidence_hash,
                    "facts": normalized,
                    "policy_hash": POLICY_HASH,
                    "at_utc": now,
                },
            )
            connection.execute("COMMIT")
        return self.status()

    def trip_safety(
        self,
        *,
        reason_code: str,
        facts: Mapping[str, object],
    ) -> AutonomyStatus:
        """Immediately remove new-entry authority after any fixed safety failure."""

        if not _REASON.fullmatch(reason_code):
            raise AutonomyError("reason_code must be a bounded uppercase identifier")
        normalized = self._validated_facts(facts)
        if normalized.get("safety_failure_detected") is not True:
            raise AutonomyError("safety_failure_detected evidence is required")
        committed: AutonomyStatus | None = None
        with self._connection() as connection:
            connection.execute("BEGIN IMMEDIATE")
            bootstrap_complete = self._bootstrap_valid(connection)
            state_metadata = connection.execute(
                "SELECT typeof(state) AS state_type,"
                "typeof(revision) AS revision_type,"
                "typeof(policy_hash) AS policy_type,"
                "LENGTH(CAST(state AS BLOB)) AS state_bytes,"
                "LENGTH(CAST(policy_hash AS BLOB)) AS policy_bytes "
                "FROM autonomy_state_v1 WHERE singleton=1"
            ).fetchone()
            if state_metadata is None or (
                str(state_metadata["state_type"]) != "text"
                or str(state_metadata["revision_type"]) != "integer"
                or str(state_metadata["policy_type"]) != "text"
                or not isinstance(state_metadata["state_bytes"], int)
                or not isinstance(state_metadata["policy_bytes"], int)
                or state_metadata["state_bytes"] > 64
                or state_metadata["policy_bytes"] != 64
            ):
                connection.execute("ROLLBACK")
                raise AutonomyError("autonomy policy state is unavailable or mismatched")
            row = connection.execute(
                "SELECT state,revision,policy_hash FROM autonomy_state_v1 WHERE singleton=1"
            ).fetchone()
            if (
                row is None
                or not isinstance(row["state"], str)
                or not isinstance(row["revision"], int)
                or isinstance(row["revision"], bool)
                or not isinstance(row["policy_hash"], str)
                or row["policy_hash"] != POLICY_HASH
            ):
                connection.execute("ROLLBACK")
                raise AutonomyError("autonomy policy state is unavailable or mismatched")
            try:
                source = AutonomyState(row["state"])
            except ValueError:
                connection.execute("ROLLBACK")
                raise AutonomyError(
                    "autonomy policy state is unavailable or mismatched"
                ) from None
            if source in _FAILURE_SEQUENCE:
                connection.execute("ROLLBACK")
                raise AutonomyError("failure recovery is already in progress")
            if source is AutonomyState.BOOTSTRAP_REQUIRED:
                connection.execute("ROLLBACK")
                raise AutonomyError("bootstrap-required state has no order authority to revoke")
            now = self._now_utc()
            connection.execute(
                "UPDATE autonomy_state_v1 SET state=?,revision=?,updated_at_utc=?,last_reason_code=? WHERE singleton=1",
                (
                    AutonomyState.NO_NEW_ENTRIES.value,
                    int(row["revision"]) + 1,
                    now.isoformat(),
                    reason_code,
                ),
            )
            self._append_event(
                connection,
                {
                    "event_type": "safety_trip",
                    "source": source.value,
                    "target": AutonomyState.NO_NEW_ENTRIES.value,
                    "reason_code": reason_code,
                    "facts": normalized,
                    "policy_hash": POLICY_HASH,
                    "at_utc": now,
                },
            )
            connection.execute("COMMIT")
            committed = AutonomyStatus(
                state=AutonomyState.NO_NEW_ENTRIES,
                revision=int(row["revision"]) + 1,
                bootstrap_complete=bootstrap_complete,
                policy_hash=POLICY_HASH,
                last_transition_at_utc=now,
                last_reason_code=reason_code,
                deterministic_execution_policy=STRATEGY_ID,
                adaptive_model_authority="SHADOW_ONLY",
                strategy_edge_claim=STRATEGY_EDGE_CLAIM,
                paper_order_authority="DISABLED",
                live_money_authority=LIVE_MONEY_AUTHORITY,
            )
        assert committed is not None
        return committed

    @contextmanager
    def execution_authority_fence(
        self,
        *,
        expected_revision: int,
    ) -> Iterator[int]:
        """Linearize one new-entry persistence or reservation against revocation.

        The controller write lock is deliberately held only around the final
        ENTRY authority plus durable intent persistence, or around durable
        dispatch reservation/proof issuance. A reservation committed under
        the exact revision is the authority ordering point: a later safety
        trip does not wait on broker I/O and recovery reconciles that one-use,
        same-client-ID in-flight submission. Exact owner-scoped cleanup never
        uses this fence and cannot be delayed by missing new-entry authority.
        """

        if (
            not isinstance(expected_revision, int)
            or isinstance(expected_revision, bool)
            or expected_revision < 0
        ):
            raise AutonomyError("execution fence revision is invalid")
        connection = self._connect_execution_fence()
        transaction_started = False
        try:
            snapshot = self._bounded_execution_event_snapshot(connection)
            connection.execute("PRAGMA busy_timeout = 250")
            connection.execute("BEGIN IMMEDIATE")
            transaction_started = True
            current_data_version = int(
                connection.execute("PRAGMA data_version").fetchone()[0]
            )
            head = connection.execute(
                "SELECT sequence,event_hash,typeof(event_hash) AS hash_type "
                "FROM autonomy_events_v1 "
                "ORDER BY sequence DESC LIMIT 1"
            ).fetchone()
            if head is not None and (
                str(head["hash_type"]) != "text"
                or not isinstance(head["event_hash"], str)
                or re.fullmatch(r"[0-9a-f]{64}", head["event_hash"]) is None
            ):
                raise AutonomyError("execution fence event-chain head is invalid")
            current_head = (
                0 if head is None else int(head["sequence"]),
                "" if head is None else head["event_hash"],
            )
            receipt = connection.execute(
                "SELECT receipt_id,receipt_sha256,"
                "typeof(receipt_id) AS id_type,"
                "typeof(receipt_sha256) AS hash_type "
                "FROM autonomy_bootstrap_v1 "
                "WHERE singleton=1"
            ).fetchone()
            if receipt is not None and (
                str(receipt["id_type"]) != "text"
                or str(receipt["hash_type"]) != "text"
                or not isinstance(receipt["receipt_id"], str)
                or not isinstance(receipt["receipt_sha256"], str)
                or re.fullmatch(r"bootstrap_[0-9a-f]{24}", receipt["receipt_id"])
                is None
                or re.fullmatch(r"[0-9a-f]{64}", receipt["receipt_sha256"])
                is None
            ):
                raise AutonomyError("execution fence bootstrap token is invalid")
            current_receipt = (
                "" if receipt is None else receipt["receipt_id"],
                "" if receipt is None else receipt["receipt_sha256"],
            )
            if (
                current_data_version != snapshot[0]
                or current_head != snapshot[1]
                or current_receipt != snapshot[2]
            ):
                raise AutonomyError("execution fence event-chain snapshot changed")
            row = connection.execute(
                "SELECT state,revision,policy_hash,updated_at_utc,last_reason_code,"
                "typeof(state) AS state_type,typeof(revision) AS revision_type,"
                "typeof(policy_hash) AS policy_type,"
                "typeof(updated_at_utc) AS updated_type,"
                "typeof(last_reason_code) AS reason_type "
                "FROM autonomy_state_v1 "
                "WHERE singleton=1"
            ).fetchone()
            if row is None or any(
                str(row[name]) != expected
                for name, expected in (
                    ("state_type", "text"),
                    ("revision_type", "integer"),
                    ("policy_type", "text"),
                    ("updated_type", "text"),
                    ("reason_type", "text"),
                )
            ):
                raise AutonomyError(
                    "execution fence policy state is unavailable or mismatched"
                )
            state_token = (
                row["state"],
                int(row["revision"]),
                row["policy_hash"],
                row["updated_at_utc"],
                row["last_reason_code"],
            )
            if state_token != snapshot[3]:
                raise AutonomyError("execution fence state differs from event ledger")
            state = AutonomyState(row["state"])
            revision = int(row["revision"])
            if revision != expected_revision:
                raise AutonomyError("execution fence controller revision changed")
            if state not in {
                AutonomyState.DETERMINISTIC_CANARY_ACTIVE,
                AutonomyState.ADAPTIVE_SHADOW_ACTIVE,
                AutonomyState.ADAPTIVE_CANARY_ACTIVE,
                AutonomyState.BOUNDED_ADAPTIVE_CHAMPION,
            }:
                raise AutonomyError("execution fence new-entry authority is revoked")
            if not self._runtime_entry_authority_verified(connection):
                raise AutonomyError(
                    "execution fence runtime host proof is unavailable"
                )
            yield revision
            connection.execute("COMMIT")
            transaction_started = False
        except BaseException:
            if transaction_started:
                try:
                    connection.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
            raise
        finally:
            connection.close()

    def _bounded_execution_event_snapshot(
        self,
        connection: sqlite3.Connection,
        *,
        require_bootstrap: bool = True,
    ) -> tuple[
        int,
        tuple[int, str],
        tuple[str, str],
        tuple[str, int, str, str, str],
    ]:
        transaction_started = False
        try:
            connection.execute("BEGIN")
            transaction_started = True
            data_version = int(connection.execute("PRAGMA data_version").fetchone()[0])
            metadata = connection.execute(
                "SELECT sequence,typeof(sequence) AS sequence_type,"
                "typeof(prior_hash) AS prior_type,"
                "typeof(event_hash) AS hash_type,"
                "typeof(event_json) AS json_type,"
                "LENGTH(CAST(prior_hash AS BLOB)) AS prior_bytes,"
                "LENGTH(CAST(event_hash AS BLOB)) AS hash_bytes,"
                "LENGTH(CAST(event_json AS BLOB)) AS json_bytes "
                "FROM autonomy_events_v1 ORDER BY sequence LIMIT ?",
                (_EXECUTION_FENCE_MAX_EVENTS + 1,),
            ).fetchall()
            if len(metadata) > _EXECUTION_FENCE_MAX_EVENTS:
                raise AutonomyError("execution fence event-chain bounds exceeded")
            total_bytes = 0
            for expected_sequence, row in enumerate(metadata, start=1):
                lengths = (
                    row["prior_bytes"],
                    row["hash_bytes"],
                    row["json_bytes"],
                )
                if (
                    str(row["sequence_type"]) != "integer"
                    or int(row["sequence"]) != expected_sequence
                    or str(row["prior_type"]) != "text"
                    or str(row["hash_type"]) != "text"
                    or str(row["json_type"]) != "text"
                    or any(not isinstance(value, int) for value in lengths)
                    or row["prior_bytes"] != 64
                    or row["hash_bytes"] != 64
                    or row["json_bytes"] > _EXECUTION_FENCE_MAX_EVENT_BYTES
                ):
                    raise AutonomyError("execution fence event-chain bounds exceeded")
                total_bytes += sum(lengths)
                if total_bytes > _EXECUTION_FENCE_MAX_EVENT_BYTES_TOTAL:
                    raise AutonomyError("execution fence event-chain bounds exceeded")
            events = connection.execute(
                "SELECT sequence,prior_hash,event_hash,event_json "
                "FROM autonomy_events_v1 ORDER BY sequence LIMIT ?",
                (_EXECUTION_FENCE_MAX_EVENTS + 1,),
            ).fetchall()
            if len(events) != len(metadata):
                raise AutonomyError("execution fence event-chain snapshot changed")
            prior = "0" * 64
            projected_state: tuple[str, int, str, str, str] | None = None
            projected_receipt_token: tuple[str, str] | None = None
            for expected_sequence, row in enumerate(events, start=1):
                if int(row["sequence"]) != expected_sequence:
                    raise AutonomyError("execution fence event-chain sequence is invalid")
                prior_hash = row["prior_hash"]
                event_hash = row["event_hash"]
                event_json = row["event_json"]
                if (
                    not isinstance(prior_hash, str)
                    or not isinstance(event_hash, str)
                    or not isinstance(event_json, str)
                    or re.fullmatch(r"[0-9a-f]{64}", prior_hash) is None
                    or re.fullmatch(r"[0-9a-f]{64}", event_hash) is None
                    or prior_hash != prior
                ):
                    raise AutonomyError("execution fence event-chain hash is invalid")
                try:
                    document = json.loads(event_json)
                except (json.JSONDecodeError, TypeError):
                    raise AutonomyError("execution fence event-chain JSON is invalid") from None
                if (
                    not isinstance(document, Mapping)
                    or document.get("prior_hash") != prior
                    or _sha256(document) != event_hash
                ):
                    raise AutonomyError(
                        "execution fence event-chain content hash is invalid"
                    )
                event_type = document.get("event_type")
                if projected_state is None:
                    initial_policy = document.get("policy_hash")
                    initial_at = document.get("at_utc")
                    if (
                        event_type != "autonomy_initialized"
                        or document.get("state")
                        != AutonomyState.BOOTSTRAP_REQUIRED.value
                        or not isinstance(initial_policy, str)
                        or re.fullmatch(r"[0-9a-f]{64}", initial_policy) is None
                        or not isinstance(initial_at, str)
                    ):
                        raise AutonomyError("execution fence initial event is invalid")
                    projected_state = (
                        AutonomyState.BOOTSTRAP_REQUIRED.value,
                        0,
                        initial_policy,
                        initial_at,
                        "INITIALIZED_FAIL_CLOSED",
                    )
                elif event_type == "autonomy_policy_migrated_fail_closed":
                    if (
                        projected_state[0] != AutonomyState.BOOTSTRAP_REQUIRED.value
                        or projected_state[1] != 0
                        or document.get("state") != projected_state[0]
                        or document.get("revision") != 0
                        or document.get("prior_policy_hash") != projected_state[2]
                        or document.get("policy_hash") != POLICY_HASH
                    ):
                        raise AutonomyError("execution fence policy migration is invalid")
                    projected_state = (
                        projected_state[0],
                        projected_state[1],
                        POLICY_HASH,
                        projected_state[3],
                        projected_state[4],
                    )
                elif event_type == "one_time_bootstrap_acknowledged":
                    event_receipt_id = document.get("receipt_id")
                    event_receipt_sha256 = document.get("receipt_sha256")
                    if (
                        projected_receipt_token is not None
                        or document.get("policy_hash") != projected_state[2]
                        or not isinstance(event_receipt_id, str)
                        or not isinstance(event_receipt_sha256, str)
                        or re.fullmatch(
                            r"bootstrap_[0-9a-f]{24}", event_receipt_id
                        )
                        is None
                        or re.fullmatch(
                            r"[0-9a-f]{64}", event_receipt_sha256
                        )
                        is None
                        or event_receipt_id
                        != "bootstrap_" + event_receipt_sha256[:24]
                    ):
                        raise AutonomyError("execution fence bootstrap event is invalid")
                    projected_receipt_token = (
                        event_receipt_id,
                        event_receipt_sha256,
                    )
                elif event_type in {"machine_gate_transition", "safety_trip"}:
                    target = document.get("target")
                    reason = document.get("reason_code")
                    at_utc = document.get("at_utc")
                    try:
                        target_state = AutonomyState(target)
                    except (TypeError, ValueError):
                        raise AutonomyError("execution fence transition target is invalid") from None
                    if (
                        document.get("source") != projected_state[0]
                        or document.get("policy_hash") != projected_state[2]
                        or not isinstance(reason, str)
                        or _REASON.fullmatch(reason) is None
                        or not isinstance(at_utc, str)
                    ):
                        raise AutonomyError("execution fence transition event is invalid")
                    projected_state = (
                        target_state.value,
                        projected_state[1] + 1,
                        projected_state[2],
                        at_utc,
                        reason,
                    )
                else:
                    raise AutonomyError("execution fence event type is invalid")
                prior = event_hash
            if projected_state is None or projected_state[2] != POLICY_HASH:
                raise AutonomyError("execution fence event projection is invalid")
            last_sequence = 0 if not events else int(events[-1]["sequence"])
            head_hash = "" if not events else events[-1]["event_hash"]
            receipt_metadata = connection.execute(
                "SELECT "
                "typeof(receipt_id) AS id_type,"
                "typeof(receipt_json) AS json_type,"
                "typeof(receipt_sha256) AS hash_type,"
                "LENGTH(CAST(receipt_id AS BLOB)) AS id_bytes,"
                "LENGTH(CAST(receipt_json AS BLOB)) AS receipt_bytes,"
                "LENGTH(CAST(receipt_sha256 AS BLOB)) AS hash_bytes "
                "FROM autonomy_bootstrap_v1 WHERE singleton=1"
            ).fetchone()
            if receipt_metadata is None:
                if require_bootstrap:
                    raise AutonomyError("execution fence bootstrap authority is invalid")
                receipt_token = ("", "")
            elif (
                str(receipt_metadata["id_type"]) != "text"
                or str(receipt_metadata["json_type"]) != "text"
                or str(receipt_metadata["hash_type"]) != "text"
                or not all(
                    isinstance(receipt_metadata[name], int)
                    for name in ("id_bytes", "receipt_bytes", "hash_bytes")
                )
                or receipt_metadata["id_bytes"] != 34
                or receipt_metadata["hash_bytes"] != 64
                or receipt_metadata["receipt_bytes"]
                > _EXECUTION_FENCE_MAX_EVENT_BYTES
            ):
                raise AutonomyError("execution fence bootstrap authority is invalid")
            else:
                receipt = connection.execute(
                    "SELECT receipt_id,receipt_json,receipt_sha256 "
                    "FROM autonomy_bootstrap_v1 WHERE singleton=1"
                ).fetchone()
                if (
                    receipt is None
                    or not isinstance(receipt["receipt_id"], str)
                    or not isinstance(receipt["receipt_json"], str)
                    or not isinstance(receipt["receipt_sha256"], str)
                or re.fullmatch(r"bootstrap_[0-9a-f]{24}", receipt["receipt_id"])
                is None
                or re.fullmatch(r"[0-9a-f]{64}", receipt["receipt_sha256"])
                is None
                ):
                    raise AutonomyError("execution fence bootstrap authority is invalid")
                try:
                    receipt_document = json.loads(receipt["receipt_json"])
                except (json.JSONDecodeError, TypeError):
                    raise AutonomyError(
                        "execution fence bootstrap authority is invalid"
                    ) from None
                if (
                    not isinstance(receipt_document, Mapping)
                    or _sha256(receipt_document) != receipt["receipt_sha256"]
                    or receipt["receipt_id"]
                    != "bootstrap_" + receipt["receipt_sha256"][:24]
                    or receipt_document.get("policy_hash") != POLICY_HASH
                    or receipt_document.get("acknowledgement")
                    != BOOTSTRAP_ACKNOWLEDGEMENT
                    or receipt_document.get("paper_host") != PAPER_HOST
                    or receipt_document.get("live_money_authority")
                    != LIVE_MONEY_AUTHORITY
                    or receipt_document.get("credential_rotation_confirmed") is not True
                    or receipt_document.get("private_credentials_present") is not True
                    or receipt_document.get("platform_automation_enabled") is not True
                ):
                    raise AutonomyError("execution fence bootstrap authority is invalid")
                receipt_token = (
                    receipt["receipt_id"],
                    receipt["receipt_sha256"],
                )
            if receipt_token != (projected_receipt_token or ("", "")):
                raise AutonomyError(
                    "execution fence bootstrap event differs from durable receipt"
                )
            state_metadata = connection.execute(
                "SELECT typeof(state) AS state_type,"
                "typeof(revision) AS revision_type,"
                "typeof(policy_hash) AS policy_type,"
                "typeof(updated_at_utc) AS updated_type,"
                "typeof(last_reason_code) AS reason_type,"
                "LENGTH(CAST(state AS BLOB)) AS state_bytes,"
                "LENGTH(CAST(policy_hash AS BLOB)) AS policy_bytes,"
                "LENGTH(CAST(updated_at_utc AS BLOB)) AS updated_bytes,"
                "LENGTH(CAST(last_reason_code AS BLOB)) AS reason_bytes "
                "FROM autonomy_state_v1 WHERE singleton=1"
            ).fetchone()
            if state_metadata is None or any(
                str(state_metadata[name]) != expected
                for name, expected in (
                    ("state_type", "text"),
                    ("revision_type", "integer"),
                    ("policy_type", "text"),
                    ("updated_type", "text"),
                    ("reason_type", "text"),
                )
            ):
                raise AutonomyError(
                    "execution fence policy state is unavailable or mismatched"
                )
            state_lengths = tuple(
                state_metadata[name]
                for name in (
                    "state_bytes",
                    "policy_bytes",
                    "updated_bytes",
                    "reason_bytes",
                )
            )
            if (
                any(not isinstance(value, int) for value in state_lengths)
                or state_metadata["state_bytes"] > 64
                or state_metadata["policy_bytes"] != 64
                or state_metadata["updated_bytes"] > 64
                or state_metadata["reason_bytes"] > 128
            ):
                raise AutonomyError("execution fence policy state bounds exceeded")
            state_row = connection.execute(
                "SELECT state,revision,policy_hash,updated_at_utc,last_reason_code "
                "FROM autonomy_state_v1 WHERE singleton=1"
            ).fetchone()
            if state_row is None:
                raise AutonomyError(
                    "execution fence policy state is unavailable or mismatched"
                )
            state_token = (
                state_row["state"],
                int(state_row["revision"]),
                state_row["policy_hash"],
                state_row["updated_at_utc"],
                state_row["last_reason_code"],
            )
            try:
                AutonomyState(state_token[0])
                updated_at = datetime.fromisoformat(state_token[3])
            except (TypeError, ValueError):
                raise AutonomyError("execution fence policy state is invalid") from None
            if (
                updated_at.tzinfo is None
                or re.fullmatch(r"[0-9a-f]{64}", state_token[2]) is None
                or _REASON.fullmatch(state_token[4]) is None
                or state_token != projected_state
            ):
                raise AutonomyError("execution fence state differs from event ledger")
            connection.execute("COMMIT")
            transaction_started = False
            return (
                data_version,
                (last_sequence, head_hash),
                receipt_token,
                state_token,
            )
        except BaseException:
            if transaction_started:
                try:
                    connection.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
            raise

    def _verify_event_chain(self, connection: sqlite3.Connection) -> int:
        prior = "0" * 64
        count = 0
        rows = connection.execute(
            "SELECT prior_hash,event_hash,event_json FROM autonomy_events_v1 ORDER BY sequence"
        ).fetchall()
        for row in rows:
            if str(row["prior_hash"]) != prior:
                raise AutonomyError("autonomy event chain prior hash is invalid")
            try:
                document = json.loads(str(row["event_json"]))
            except (json.JSONDecodeError, TypeError):
                raise AutonomyError("autonomy event chain JSON is invalid") from None
            if not isinstance(document, Mapping):
                raise AutonomyError("autonomy event chain document is invalid")
            if document.get("prior_hash") != prior or _sha256(document) != str(
                row["event_hash"]
            ):
                raise AutonomyError("autonomy event chain content hash is invalid")
            prior = str(row["event_hash"])
            count += 1
        return count

    def verify_event_chain(self) -> int:
        with self._connection() as connection:
            return self._verify_event_chain(connection)

    def set_runtime_entry_authority(
        self,
        *,
        verified: bool,
        reason_code: str,
    ) -> None:
        """Publish a transient host-proof fence without changing lifecycle state."""

        if not isinstance(verified, bool) or not _REASON.fullmatch(reason_code):
            raise AutonomyError("runtime entry-authority evidence is invalid")
        with self._connection() as connection:
            connection.execute("BEGIN IMMEDIATE")
            changed = connection.execute(
                "UPDATE autonomy_runtime_entry_authority_v1 SET "
                "verified=?,reason_code=?,updated_at_utc=? WHERE singleton=1",
                (int(verified), reason_code, self._now_utc().isoformat()),
            ).rowcount
            if changed != 1:
                connection.execute("ROLLBACK")
                raise AutonomyError("runtime entry-authority fence is unavailable")
            connection.execute("COMMIT")

    def _runtime_entry_authority_verified(
        self, connection: sqlite3.Connection
    ) -> bool:
        metadata = connection.execute(
            "SELECT typeof(verified) AS verified_type,"
            "typeof(reason_code) AS reason_type,"
            "typeof(updated_at_utc) AS updated_type,verified,reason_code,updated_at_utc "
            "FROM autonomy_runtime_entry_authority_v1 WHERE singleton=1"
        ).fetchone()
        if metadata is None or any(
            str(metadata[name]) != expected
            for name, expected in (
                ("verified_type", "integer"),
                ("reason_type", "text"),
                ("updated_type", "text"),
            )
        ):
            raise AutonomyError("runtime entry-authority fence is unavailable")
        try:
            observed_at = datetime.fromisoformat(str(metadata["updated_at_utc"]))
        except (TypeError, ValueError):
            raise AutonomyError("runtime entry-authority timestamp is invalid") from None
        if observed_at.tzinfo is None:
            raise AutonomyError("runtime entry-authority timestamp is invalid")
        if not _REASON.fullmatch(str(metadata["reason_code"])):
            raise AutonomyError("runtime entry-authority reason is invalid")
        age = self._now_utc() - observed_at.astimezone(UTC)
        return (
            int(metadata["verified"]) == 1
            and timedelta(0) <= age <= RUNTIME_ENTRY_AUTHORITY_TTL
        )

    def status(self) -> AutonomyStatus:
        connection = self._connect_execution_fence()
        try:
            snapshot = self._bounded_execution_event_snapshot(
                connection,
                require_bootstrap=False,
            )
            if int(connection.execute("PRAGMA data_version").fetchone()[0]) != snapshot[0]:
                raise AutonomyError("autonomy status snapshot changed")
            state_token = snapshot[3]
            runtime_entry_authority_verified = (
                self._runtime_entry_authority_verified(connection)
            )
            state = AutonomyState(state_token[0])
            bootstrap = bool(snapshot[2][0])
            try:
                updated_at = datetime.fromisoformat(state_token[3])
            except (TypeError, ValueError):
                raise AutonomyError("autonomy state timestamp is invalid") from None
        finally:
            connection.close()
        order_capable = state in {
            AutonomyState.DETERMINISTIC_CANARY_ACTIVE,
            AutonomyState.ADAPTIVE_SHADOW_ACTIVE,
            AutonomyState.ADAPTIVE_CANARY_ACTIVE,
            AutonomyState.BOUNDED_ADAPTIVE_CHAMPION,
        }
        if state is AutonomyState.ADAPTIVE_CANARY_ACTIVE:
            adaptive_authority = "TINY_PAPER_CANARY"
        elif state is AutonomyState.BOUNDED_ADAPTIVE_CHAMPION:
            adaptive_authority = "BOUNDED_PAPER_CHAMPION"
        else:
            adaptive_authority = "SHADOW_ONLY"
        return AutonomyStatus(
            state=state,
            revision=state_token[1],
            bootstrap_complete=bootstrap,
            policy_hash=POLICY_HASH,
            last_transition_at_utc=updated_at,
            last_reason_code=state_token[4],
            deterministic_execution_policy=STRATEGY_ID,
            adaptive_model_authority=adaptive_authority,
            strategy_edge_claim=STRATEGY_EDGE_CLAIM,
            paper_order_authority=(
                "DISABLED_RISK_BUDGET_SNAPSHOT_REQUIRED"
                if order_capable and runtime_entry_authority_verified
                else "DISABLED"
            ),
            live_money_authority=LIVE_MONEY_AUTHORITY,
        )


__all__ = [
    "AUTONOMOUS_CANARY_LIMITS",
    "BROKER_LIFECYCLE_VALIDATION_LIMITS",
    "AutonomyController",
    "AutonomyError",
    "AutonomyState",
    "AutonomyStatus",
    "BOOTSTRAP_ACKNOWLEDGEMENT",
    "BootstrapReceipt",
    "LIVE_MONEY_AUTHORITY",
    "GITHUB_RUNTIME_AUTHORITY",
    "INITIAL_CANARY_PROFILE_ID",
    "PAPER_HOST",
    "PAPER_CANARY_RISK_POLICY_HASH",
    "POLICY_HASH",
    "PRODUCTION_PAPER_RISK_PROFILE",
    "active_production_paper_risk_profile",
    "STRATEGY_EDGE_CLAIM",
    "STRATEGY_ID",
]
