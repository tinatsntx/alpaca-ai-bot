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
from datetime import datetime, timezone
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

_REQUIRED_GATES: Mapping[tuple[AutonomyState, AutonomyState], frozenset[str]] = {
    (
        AutonomyState.BOOTSTRAP_REQUIRED,
        AutonomyState.READ_ONLY_PREFLIGHT,
    ): frozenset(
        {
            "bootstrap_receipt_valid",
            "credential_rotation_confirmed",
            "private_credentials_present",
            "windows_automation_enabled",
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
        prior = connection.execute(
            "SELECT event_hash FROM autonomy_events_v1 ORDER BY sequence DESC LIMIT 1"
        ).fetchone()
        prior_hash = "0" * 64 if prior is None else str(prior["event_hash"])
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
        windows_automation_enabled: bool,
    ) -> BootstrapReceipt:
        """Persist the sole human enablement; never infer or synthesize it."""

        if exact_acknowledgement != BOOTSTRAP_ACKNOWLEDGEMENT:
            raise AutonomyError("exact one-time paper autonomy acknowledgement is required")
        if not all(
            value is True
            for value in (
                credential_rotation_confirmed,
                private_credentials_present,
                windows_automation_enabled,
            )
        ):
            raise AutonomyError("every one-time bootstrap prerequisite must be explicit")
        acknowledged_at = self._now_utc()
        receipt_material = {
            "acknowledged_at_utc": acknowledged_at,
            "acknowledgement": exact_acknowledgement,
            "credential_rotation_confirmed": True,
            "private_credentials_present": True,
            "windows_automation_enabled": True,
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
        row = connection.execute(
            "SELECT receipt_json,receipt_sha256 FROM autonomy_bootstrap_v1 WHERE singleton=1"
        ).fetchone()
        if row is None:
            return False
        try:
            document = json.loads(str(row["receipt_json"]))
        except json.JSONDecodeError as exc:
            raise AutonomyError("bootstrap receipt is not valid JSON") from exc
        return (
            _sha256(document) == str(row["receipt_sha256"])
            and document.get("policy_hash") == POLICY_HASH
            and document.get("acknowledgement") == BOOTSTRAP_ACKNOWLEDGEMENT
            and document.get("paper_host") == PAPER_HOST
            and document.get("live_money_authority") == LIVE_MONEY_AUTHORITY
            and document.get("credential_rotation_confirmed") is True
            and document.get("private_credentials_present") is True
            and document.get("windows_automation_enabled") is True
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
        with self._connection() as connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute(
                "SELECT state,revision,policy_hash FROM autonomy_state_v1 WHERE singleton=1"
            ).fetchone()
            if row is None or str(row["policy_hash"]) != POLICY_HASH:
                connection.execute("ROLLBACK")
                raise AutonomyError("autonomy policy state is unavailable or mismatched")
            source = AutonomyState(str(row["state"]))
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
        return self.status()

    def verify_event_chain(self) -> int:
        prior = "0" * 64
        count = 0
        with self._connection() as connection:
            rows = connection.execute(
                "SELECT prior_hash,event_hash,event_json FROM autonomy_events_v1 ORDER BY sequence"
            ).fetchall()
        for row in rows:
            if str(row["prior_hash"]) != prior:
                raise AutonomyError("autonomy event chain prior hash is invalid")
            document = json.loads(str(row["event_json"]))
            if document.get("prior_hash") != prior or _sha256(document) != str(
                row["event_hash"]
            ):
                raise AutonomyError("autonomy event chain content hash is invalid")
            prior = str(row["event_hash"])
            count += 1
        return count

    def status(self) -> AutonomyStatus:
        self.verify_event_chain()
        with self._connection() as connection:
            row = connection.execute(
                "SELECT state,revision,policy_hash,updated_at_utc,last_reason_code FROM autonomy_state_v1 WHERE singleton=1"
            ).fetchone()
            if row is None or str(row["policy_hash"]) != POLICY_HASH:
                raise AutonomyError("autonomy policy state is unavailable or mismatched")
            state = AutonomyState(str(row["state"]))
            bootstrap = self._bootstrap_valid(connection)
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
            revision=int(row["revision"]),
            bootstrap_complete=bootstrap,
            policy_hash=POLICY_HASH,
            last_transition_at_utc=datetime.fromisoformat(str(row["updated_at_utc"])),
            last_reason_code=str(row["last_reason_code"]),
            deterministic_execution_policy=STRATEGY_ID,
            adaptive_model_authority=adaptive_authority,
            strategy_edge_claim=STRATEGY_EDGE_CLAIM,
            paper_order_authority=(
                "DISABLED_RISK_BUDGET_SNAPSHOT_REQUIRED"
                if order_capable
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
