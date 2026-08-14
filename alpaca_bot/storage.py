"""SQLite durability primitives for the V4 safety and execution core.

The store keeps the intent and outbox insert in one ``BEGIN IMMEDIATE``
transaction, provides a process lease suitable for the sole order writer, and
records append-only audit/order events.  It never stores a raw arm token.
"""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import secrets
import sqlite3
import threading
from typing import Any, Callable, Iterable, Iterator, Mapping, Sequence

from .config import AccountBinding
from .domain import (
    AuditEvent,
    OrderIntent,
    OrderPurpose,
    OrderSide,
    OrderState,
    OrderType,
    RiskDecision,
    RiskProfileName,
    TimeInForce,
    TradeCandidate,
    canonical_json,
    finite_decimal,
    require_identifier,
    require_symbol,
    require_utc,
    stable_digest,
    utc_now,
)


class StorageError(RuntimeError):
    pass


class LeaseUnavailable(StorageError):
    pass


class LeaseLost(StorageError):
    pass


class IntentCollision(StorageError):
    pass


class DispatchProofError(StorageError):
    pass


class StoredTransitionConflict(StorageError):
    def __init__(self, intent_id: str, current: OrderState, requested: OrderState) -> None:
        super().__init__(
            f"intent {intent_id} is {current.value}; cannot store {requested.value}"
        )
        self.intent_id = intent_id
        self.current = current
        self.requested = requested


_PENDING_ENTRY_STATES = frozenset(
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

# Exit reservations remain outstanding until the broker reaches a terminal
# state.  Only one may exist for a run/symbol so two stale callers cannot each
# reserve and sell the same proven quantity.
_PENDING_EXIT_STATES = _PENDING_ENTRY_STATES


@dataclass(frozen=True, slots=True)
class StoredIntent:
    intent: OrderIntent
    candidate: TradeCandidate
    risk_decision: RiskDecision
    state: OrderState
    submission_attempts: int
    broker_order_id: str | None
    last_error_code: str | None
    created_at_utc: datetime
    updated_at_utc: datetime
    approval_expires_at_utc: datetime
    approval_snapshot: Mapping[str, Any]


@dataclass(frozen=True, slots=True)
class LeaseRecord:
    name: str
    owner_id: str
    acquired_at_utc: datetime
    heartbeat_at_utc: datetime
    expires_at_utc: datetime


_SENSITIVE_KEY_PARTS = (
    "secret",
    "token",
    "password",
    "authorization",
    "api_key",
    "apikey",
    "credential",
    "cookie",
)


def _to_db_time(value: datetime) -> str:
    return require_utc(value, "datetime").isoformat(timespec="microseconds")


def _from_db_time(value: str) -> datetime:
    parsed = datetime.fromisoformat(value)
    return require_utc(parsed, "stored datetime")


def token_digest(raw_token: str) -> str:
    if not isinstance(raw_token, str) or not raw_token:
        raise ValueError("arm token cannot be blank")
    return hashlib.sha256(raw_token.encode("utf-8")).hexdigest()


def _valid_lease_acquisition_token(value: object) -> bool:
    """Recognize an opaque, process-held lease acquisition capability."""

    return (
        isinstance(value, str)
        and len(value) == 64
        and all(character in "0123456789abcdef" for character in value)
    )


def _require_lease_acquisition_token(value: object) -> str:
    if not _valid_lease_acquisition_token(value):
        raise ValueError("lease acquisition token is invalid")
    assert isinstance(value, str)
    return value


def redact_details(value: Any, key: str = "") -> Any:
    """Remove secret-like fields before they enter durable audit data."""

    lowered = key.lower()
    if any(part in lowered for part in _SENSITIVE_KEY_PARTS):
        return "[REDACTED]"
    if isinstance(value, Mapping):
        return {str(k): redact_details(v, str(k)) for k, v in value.items()}
    if isinstance(value, (list, tuple, set, frozenset)):
        return [redact_details(item) for item in value]
    if isinstance(value, datetime):
        return _to_db_time(value)
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise ValueError("audit decimals must be finite")
        return format(value, "f")
    if isinstance(value, (str, int, bool)) or value is None:
        return value
    return f"<{type(value).__name__}>"


class CoreStore:
    """Thread-safe SQLite store used by one local V4 process."""

    def __init__(self, path: str | Path) -> None:
        self.path = str(path)
        self._lock = threading.RLock()
        self._closed = False
        self._connection = sqlite3.connect(
            self.path,
            isolation_level=None,
            timeout=5.0,
            check_same_thread=False,
        )
        self._connection.row_factory = sqlite3.Row
        self._connection.execute("PRAGMA foreign_keys = ON")
        self._connection.execute("PRAGMA busy_timeout = 5000")
        if self.path != ":memory:":
            self._connection.execute("PRAGMA journal_mode = WAL")
            self._connection.execute("PRAGMA synchronous = FULL")
        self._initialize_schema()

    def __enter__(self) -> "CoreStore":
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def close(self) -> None:
        with self._lock:
            if not self._closed:
                self._connection.close()
                self._closed = True

    def integrity_check(self) -> bool:
        """Run SQLite's full integrity check without exposing database contents."""

        with self._lock:
            if self._closed:
                raise StorageError("store is closed")
            rows = self._connection.execute("PRAGMA integrity_check").fetchall()
        return len(rows) == 1 and str(rows[0][0]).lower() == "ok"

    def _initialize_schema(self) -> None:
        schema = """
        CREATE TABLE IF NOT EXISTS account_binding (
            singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
            account_id TEXT NOT NULL,
            enrolled_at_utc TEXT NOT NULL,
            dedicated INTEGER NOT NULL CHECK (dedicated IN (0, 1)),
            binding_version INTEGER NOT NULL CHECK (binding_version > 0),
            enrollment_process_nonce TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS leases (
            name TEXT PRIMARY KEY,
            owner_id TEXT NOT NULL,
            acquisition_token TEXT NOT NULL,
            acquired_at_utc TEXT NOT NULL,
            heartbeat_at_utc TEXT NOT NULL,
            expires_at_utc TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS arm_tokens (
            token_hash TEXT PRIMARY KEY,
            run_id TEXT NOT NULL,
            account_hash TEXT NOT NULL,
            profile TEXT NOT NULL,
            issued_at_utc TEXT NOT NULL,
            expires_at_utc TEXT NOT NULL,
            revoked_at_utc TEXT
        );

        CREATE TABLE IF NOT EXISTS percentage_execution_authorities_v1 (
            authority_id TEXT PRIMARY KEY,
            run_id TEXT NOT NULL,
            source_candidate_id TEXT NOT NULL,
            decision_sha256 TEXT NOT NULL UNIQUE,
            candidate_proof_sha256 TEXT NOT NULL UNIQUE,
            authority_sha256 TEXT NOT NULL UNIQUE,
            authority_json TEXT NOT NULL,
            issued_at_utc TEXT NOT NULL,
            expires_at_utc TEXT NOT NULL,
            consumed_by_intent_id TEXT UNIQUE,
            consumed_at_utc TEXT
        );

        CREATE TABLE IF NOT EXISTS system_state (
            singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
            frozen INTEGER NOT NULL CHECK (frozen IN (0, 1)),
            reason TEXT,
            updated_at_utc TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS order_intents (
            intent_id TEXT PRIMARY KEY,
            client_order_id TEXT NOT NULL UNIQUE,
            run_id TEXT NOT NULL,
            candidate_id TEXT NOT NULL,
            symbol TEXT NOT NULL,
            purpose TEXT NOT NULL,
            payload_json TEXT NOT NULL,
            candidate_json TEXT NOT NULL,
            risk_json TEXT NOT NULL,
            approval_snapshot_json TEXT NOT NULL,
            approval_expires_at_utc TEXT NOT NULL,
            lease_acquisition_token TEXT,
            state TEXT NOT NULL,
            submission_attempts INTEGER NOT NULL DEFAULT 0,
            broker_order_id TEXT,
            last_error_code TEXT,
            created_at_utc TEXT NOT NULL,
            updated_at_utc TEXT NOT NULL
        );

        CREATE INDEX IF NOT EXISTS ix_order_intents_run_state
        ON order_intents(run_id, state);

        CREATE INDEX IF NOT EXISTS ix_order_intents_symbol_purpose_state
        ON order_intents(symbol, purpose, state);

        CREATE INDEX IF NOT EXISTS ix_order_intents_run_symbol_purpose_state
        ON order_intents(run_id, symbol, purpose, state);

        CREATE TABLE IF NOT EXISTS outbox (
            intent_id TEXT PRIMARY KEY REFERENCES order_intents(intent_id),
            status TEXT NOT NULL,
            available_at_utc TEXT NOT NULL,
            claimed_by TEXT,
            claim_expires_at_utc TEXT
        );

        CREATE TABLE IF NOT EXISTS dispatch_proofs (
            proof_hash TEXT PRIMARY KEY,
            intent_id TEXT NOT NULL REFERENCES order_intents(intent_id),
            action TEXT NOT NULL CHECK (action IN ('submit', 'cancel')),
            issued_at_utc TEXT NOT NULL,
            expires_at_utc TEXT NOT NULL,
            lease_acquisition_token TEXT NOT NULL,
            consumed_at_utc TEXT
        );

        CREATE INDEX IF NOT EXISTS ix_dispatch_proofs_intent_action
        ON dispatch_proofs(intent_id, action, consumed_at_utc);

        CREATE TABLE IF NOT EXISTS order_events (
            event_id TEXT PRIMARY KEY,
            intent_id TEXT NOT NULL REFERENCES order_intents(intent_id),
            from_state TEXT,
            to_state TEXT NOT NULL,
            source TEXT NOT NULL,
            occurred_at_utc TEXT NOT NULL,
            payload_json TEXT NOT NULL
        );

        CREATE INDEX IF NOT EXISTS ix_order_events_intent_time
        ON order_events(intent_id, occurred_at_utc);

        CREATE TABLE IF NOT EXISTS owned_fills (
            fill_id TEXT PRIMARY KEY,
            client_order_id TEXT NOT NULL,
            run_id TEXT NOT NULL,
            symbol TEXT NOT NULL,
            side TEXT NOT NULL,
            quantity TEXT NOT NULL,
            price TEXT NOT NULL,
            occurred_at_utc TEXT NOT NULL,
            busted INTEGER NOT NULL DEFAULT 0 CHECK (busted IN (0, 1))
        );

        CREATE INDEX IF NOT EXISTS ix_owned_fills_run_symbol
        ON owned_fills(run_id, symbol);

        CREATE TABLE IF NOT EXISTS audit_events (
            event_id TEXT PRIMARY KEY,
            event_type TEXT NOT NULL,
            run_id TEXT,
            occurred_at_utc TEXT NOT NULL,
            details_json TEXT NOT NULL
        );
        """
        with self._lock:
            self._connection.executescript(schema)
            binding_columns = {
                row["name"]
                for row in self._connection.execute("PRAGMA table_info(account_binding)")
            }
            if "enrollment_process_nonce" not in binding_columns:
                self._connection.execute(
                    """
                    ALTER TABLE account_binding
                    ADD COLUMN enrollment_process_nonce TEXT NOT NULL DEFAULT 'legacy'
                    """
                )
            lease_columns = {
                row["name"]
                for row in self._connection.execute("PRAGMA table_info(leases)")
            }
            if "acquisition_token" not in lease_columns:
                # A pre-generation lease is diagnostic evidence only.  NULL is
                # deliberately never accepted as writer authority; the next
                # acquisition replaces it with a freshly minted capability.
                self._connection.execute(
                    "ALTER TABLE leases ADD COLUMN acquisition_token TEXT"
                )
            intent_columns = {
                row["name"]
                for row in self._connection.execute("PRAGMA table_info(order_intents)")
            }
            if "candidate_json" not in intent_columns:
                self._connection.execute(
                    "ALTER TABLE order_intents ADD COLUMN candidate_json TEXT NOT NULL DEFAULT '{}'"
                )
            if "approval_snapshot_json" not in intent_columns:
                self._connection.execute(
                    "ALTER TABLE order_intents ADD COLUMN approval_snapshot_json TEXT NOT NULL DEFAULT '{}'"
                )
            if "approval_expires_at_utc" not in intent_columns:
                self._connection.execute(
                    """
                    ALTER TABLE order_intents ADD COLUMN approval_expires_at_utc
                    TEXT NOT NULL DEFAULT '1970-01-01T00:00:00+00:00'
                    """
                )
            if "candidate_id" not in intent_columns:
                self._connection.execute(
                    "ALTER TABLE order_intents ADD COLUMN candidate_id TEXT"
                )
            if "purpose" not in intent_columns:
                self._connection.execute(
                    "ALTER TABLE order_intents ADD COLUMN purpose TEXT"
                )
            if "lease_acquisition_token" not in intent_columns:
                self._connection.execute(
                    "ALTER TABLE order_intents "
                    "ADD COLUMN lease_acquisition_token TEXT"
                )
            dispatch_proof_columns = {
                row["name"]
                for row in self._connection.execute(
                    "PRAGMA table_info(dispatch_proofs)"
                )
            }
            if "lease_acquisition_token" not in dispatch_proof_columns:
                # Legacy proofs remain readable for recovery evidence but can
                # never cross the final mutation boundary with a NULL binding.
                self._connection.execute(
                    "ALTER TABLE dispatch_proofs "
                    "ADD COLUMN lease_acquisition_token TEXT"
                )
            # Older pre-contract databases can be upgraded deterministically
            # from the immutable payload.  Missing/corrupt identity data stops
            # startup instead of silently disabling the uniqueness guard.
            identity_rows = list(
                self._connection.execute(
                    """
                    SELECT intent_id, payload_json FROM order_intents
                    WHERE candidate_id IS NULL OR candidate_id = ''
                       OR purpose IS NULL OR purpose = ''
                    """
                )
            )
            for row in identity_rows:
                try:
                    payload = json.loads(row["payload_json"])
                    candidate_id = require_identifier(
                        payload["candidate_id"], "stored candidate_id"
                    )
                    purpose = OrderPurpose(payload["purpose"]).value
                except (KeyError, TypeError, ValueError, json.JSONDecodeError) as exc:
                    raise StorageError(
                        "legacy intent lacks a valid durable candidate identity"
                    ) from exc
                self._connection.execute(
                    """
                    UPDATE order_intents SET candidate_id = ?, purpose = ?
                    WHERE intent_id = ?
                    """,
                    (candidate_id, purpose, row["intent_id"]),
                )
            try:
                self._connection.execute(
                    """
                    CREATE UNIQUE INDEX IF NOT EXISTS ux_order_intents_candidate
                    ON order_intents(run_id, candidate_id, purpose)
                    """
                )
            except sqlite3.IntegrityError as exc:
                raise StorageError(
                    "duplicate durable candidate identities require reconciliation"
                ) from exc
            self._connection.execute(
                """
                INSERT OR IGNORE INTO system_state(singleton, frozen, reason, updated_at_utc)
                VALUES(1, 0, NULL, ?)
                """,
                (_to_db_time(utc_now()),),
            )

    @contextmanager
    def _transaction(
        self,
        *,
        lock_wait_seconds: float | None = None,
        sqlite_busy_timeout_ms: int | None = None,
    ) -> Iterator[sqlite3.Connection]:
        if lock_wait_seconds is None:
            acquired = self._lock.acquire()
        else:
            if lock_wait_seconds <= 0:
                raise ValueError("transaction lock wait must be positive")
            acquired = self._lock.acquire(timeout=lock_wait_seconds)
        if not acquired:
            raise StorageError("store transaction lock is busy")
        prior_busy_timeout: int | None = None
        transaction_started = False
        transaction_error: BaseException | None = None
        try:
            if self._closed:
                raise StorageError("store is closed")
            if self._connection.in_transaction:
                raise StorageError("nested store transaction is forbidden")
            if sqlite_busy_timeout_ms is not None:
                if sqlite_busy_timeout_ms <= 0:
                    raise ValueError("SQLite busy timeout must be positive")
                prior_busy_timeout = int(
                    self._connection.execute("PRAGMA busy_timeout").fetchone()[0]
                )
                self._connection.execute(
                    f"PRAGMA busy_timeout = {int(sqlite_busy_timeout_ms)}"
                )
            self._connection.execute("BEGIN IMMEDIATE")
            transaction_started = True
            yield self._connection
            self._connection.execute("COMMIT")
            transaction_started = False
        except BaseException as exc:
            transaction_error = exc
            if transaction_started:
                try:
                    self._connection.execute("ROLLBACK")
                    transaction_started = False
                except sqlite3.Error:
                    self._closed = True
                    try:
                        self._connection.close()
                    except sqlite3.Error:
                        pass
            if (
                isinstance(exc, sqlite3.Error)
                and lock_wait_seconds is not None
            ):
                raise StorageError("bounded store transaction failed") from exc
            raise
        finally:
            try:
                restore_error: sqlite3.Error | None = None
                if prior_busy_timeout is not None and not self._closed:
                    try:
                        self._connection.execute(
                            f"PRAGMA busy_timeout = {prior_busy_timeout}"
                        )
                    except sqlite3.Error as exc:
                        restore_error = exc
                        self._closed = True
                        try:
                            self._connection.close()
                        except sqlite3.Error:
                            pass
                if restore_error is not None and transaction_error is None:
                    raise StorageError(
                        "store transaction timeout restoration failed"
                    ) from restore_error
            finally:
                self._lock.release()

    def _fetchone(self, sql: str, parameters: Sequence[Any] = ()) -> sqlite3.Row | None:
        with self._lock:
            if self._closed:
                raise StorageError("store is closed")
            return self._connection.execute(sql, parameters).fetchone()

    def _fetchall(self, sql: str, parameters: Sequence[Any] = ()) -> list[sqlite3.Row]:
        with self._lock:
            if self._closed:
                raise StorageError("store is closed")
            return list(self._connection.execute(sql, parameters).fetchall())

    # ---- account enrollment -------------------------------------------------

    def get_account_binding(self) -> AccountBinding | None:
        row = self._fetchone("SELECT * FROM account_binding WHERE singleton = 1")
        if row is None:
            return None
        return AccountBinding(
            account_id=row["account_id"],
            enrolled_at_utc=_from_db_time(row["enrolled_at_utc"]),
            dedicated=bool(row["dedicated"]),
            binding_version=int(row["binding_version"]),
            enrollment_process_nonce=row["enrollment_process_nonce"],
        )

    def enroll_account(
        self,
        account_id: str,
        *,
        dedicated: bool,
        enrollment_process_nonce: str,
        enrolled_at_utc: datetime | None = None,
    ) -> AccountBinding:
        if not isinstance(account_id, str) or not account_id.strip():
            raise ValueError("account_id cannot be blank")
        require_identifier(enrollment_process_nonce, "enrollment_process_nonce")
        now = require_utc(enrolled_at_utc or utc_now(), "enrolled_at_utc")
        with self._transaction() as connection:
            current = connection.execute(
                "SELECT * FROM account_binding WHERE singleton = 1"
            ).fetchone()
            if current is not None and current["account_id"] != account_id:
                raise StorageError("a different paper account is already enrolled")
            version = 1 if current is None else int(current["binding_version"]) + 1
            connection.execute(
                """
                INSERT INTO account_binding(
                    singleton, account_id, enrolled_at_utc, dedicated, binding_version,
                    enrollment_process_nonce
                ) VALUES(1, ?, ?, ?, ?, ?)
                ON CONFLICT(singleton) DO UPDATE SET
                    account_id = excluded.account_id,
                    enrolled_at_utc = excluded.enrolled_at_utc,
                    dedicated = excluded.dedicated,
                    binding_version = excluded.binding_version,
                    enrollment_process_nonce = excluded.enrollment_process_nonce
                """,
                (
                    account_id,
                    _to_db_time(now),
                    int(dedicated),
                    version,
                    enrollment_process_nonce,
                ),
            )
        return AccountBinding(
            account_id, now, dedicated, version, enrollment_process_nonce
        )

    # ---- single-writer lease ------------------------------------------------

    def acquire_lease(
        self,
        name: str,
        owner_id: str,
        *,
        now_utc: datetime | None = None,
        clock: Callable[[], datetime] | None = None,
        ttl: timedelta,
    ) -> str | None:
        """Acquire an expired/absent lease and return its one-generation token.

        A non-expired lease is never attachable by owner ID alone.  Repeated
        calls from the same ``SQLiteLease`` are handled idempotently by that
        object only after it proves possession of its exact current token.
        """

        require_identifier(name, "lease name")
        require_identifier(owner_id, "lease owner_id")
        if ttl <= timedelta(0):
            raise ValueError("lease ttl must be positive")
        lower_bound = (
            None if now_utc is None else require_utc(now_utc, "now_utc")
        )
        acquisition_token = secrets.token_hex(32)
        with self._transaction() as connection:
            now = require_utc(
                clock() if clock is not None else lower_bound or utc_now(),
                "lease acquisition time",
            )
            if lower_bound is not None and now < lower_bound:
                raise StorageError("lease acquisition clock regressed")
            expires = now + ttl
            row = connection.execute("SELECT * FROM leases WHERE name = ?", (name,)).fetchone()
            if row is not None:
                current_expiry = _from_db_time(row["expires_at_utc"])
                if current_expiry > now:
                    return None
                # NULL/malformed migration rows are not authoritative, but a
                # still-live legacy row remains occupied until its bounded
                # expiry so mixed-version startup cannot create split brain.
                acquired = now
            else:
                acquired = now
            connection.execute(
                """
                INSERT INTO leases(
                    name, owner_id, acquisition_token, acquired_at_utc,
                    heartbeat_at_utc, expires_at_utc
                )
                VALUES(?, ?, ?, ?, ?, ?)
                ON CONFLICT(name) DO UPDATE SET
                    owner_id = excluded.owner_id,
                    acquisition_token = excluded.acquisition_token,
                    acquired_at_utc = excluded.acquired_at_utc,
                    heartbeat_at_utc = excluded.heartbeat_at_utc,
                    expires_at_utc = excluded.expires_at_utc
                """,
                (
                    name,
                    owner_id,
                    acquisition_token,
                    _to_db_time(acquired),
                    _to_db_time(now),
                    _to_db_time(expires),
                ),
            )
        return acquisition_token

    def heartbeat_lease(
        self,
        name: str,
        owner_id: str,
        acquisition_token: str,
        *,
        now_utc: datetime | None = None,
        clock: Callable[[], datetime] | None = None,
        ttl: timedelta,
    ) -> bool:
        require_identifier(name, "lease name")
        require_identifier(owner_id, "lease owner_id")
        token = _require_lease_acquisition_token(acquisition_token)
        if ttl <= timedelta(0):
            raise ValueError("lease ttl must be positive")
        lower_bound = (
            None if now_utc is None else require_utc(now_utc, "now_utc")
        )
        with self._transaction() as connection:
            now = require_utc(
                clock() if clock is not None else lower_bound or utc_now(),
                "lease heartbeat time",
            )
            if lower_bound is not None and now < lower_bound:
                raise StorageError("lease heartbeat clock regressed")
            row = connection.execute("SELECT * FROM leases WHERE name = ?", (name,)).fetchone()
            if (
                row is None
                or row["owner_id"] != owner_id
                or not isinstance(row["acquisition_token"], str)
                or not secrets.compare_digest(row["acquisition_token"], token)
                or _from_db_time(row["expires_at_utc"]) <= now
            ):
                return False
            connection.execute(
                """
                UPDATE leases SET heartbeat_at_utc = ?, expires_at_utc = ?
                WHERE name = ? AND owner_id = ? AND acquisition_token = ?
                """,
                (
                    _to_db_time(now),
                    _to_db_time(now + ttl),
                    name,
                    owner_id,
                    token,
                ),
            )
        return True

    def release_lease(
        self, name: str, owner_id: str, acquisition_token: str
    ) -> bool:
        require_identifier(name, "lease name")
        require_identifier(owner_id, "lease owner_id")
        token = _require_lease_acquisition_token(acquisition_token)
        with self._transaction() as connection:
            cursor = connection.execute(
                "DELETE FROM leases "
                "WHERE name = ? AND owner_id = ? AND acquisition_token = ?",
                (name, owner_id, token),
            )
            return cursor.rowcount == 1

    def get_lease(self, name: str) -> LeaseRecord | None:
        row = self._fetchone("SELECT * FROM leases WHERE name = ?", (name,))
        if row is None:
            return None
        return LeaseRecord(
            name=row["name"],
            owner_id=row["owner_id"],
            acquired_at_utc=_from_db_time(row["acquired_at_utc"]),
            heartbeat_at_utc=_from_db_time(row["heartbeat_at_utc"]),
            expires_at_utc=_from_db_time(row["expires_at_utc"]),
        )

    def lease_is_held(
        self,
        name: str,
        owner_id: str,
        acquisition_token: str,
        *,
        now_utc: datetime | None = None,
        clock: Callable[[], datetime] | None = None,
    ) -> bool:
        require_identifier(name, "lease name")
        require_identifier(owner_id, "lease owner_id")
        token = _require_lease_acquisition_token(acquisition_token)
        row = self._fetchone(
            "SELECT owner_id,acquisition_token,expires_at_utc "
            "FROM leases WHERE name=?",
            (name,),
        )
        lower_bound = (
            None if now_utc is None else require_utc(now_utc, "now_utc")
        )
        now = require_utc(
            clock() if clock is not None else lower_bound or utc_now(),
            "lease observed time",
        )
        if lower_bound is not None and now < lower_bound:
            return False
        return (
            row is not None
            and row["owner_id"] == owner_id
            and isinstance(row["acquisition_token"], str)
            and secrets.compare_digest(row["acquisition_token"], token)
            and _from_db_time(row["expires_at_utc"]) > now
        )

    @staticmethod
    def _require_exact_lease(
        connection: sqlite3.Connection,
        *,
        name: str,
        owner_id: str,
        acquisition_token: str,
        now_utc: datetime,
    ) -> None:
        require_identifier(name, "lease name")
        require_identifier(owner_id, "lease owner_id")
        token = _require_lease_acquisition_token(acquisition_token)
        row = connection.execute(
            "SELECT owner_id,acquisition_token,expires_at_utc "
            "FROM leases WHERE name=?",
            (name,),
        ).fetchone()
        if (
            row is None
            or str(row["owner_id"]) != owner_id
            or not isinstance(row["acquisition_token"], str)
            or not secrets.compare_digest(row["acquisition_token"], token)
            or _from_db_time(str(row["expires_at_utc"])) <= now_utc
        ):
            raise LeaseLost("required writer lease is absent, replaced, or expired")

    # ---- bounded arm tokens -------------------------------------------------

    def store_arm_token(
        self,
        raw_token: str,
        *,
        run_id: str,
        account_hash: str,
        profile: str,
        issued_at_utc: datetime,
        expires_at_utc: datetime,
    ) -> None:
        require_identifier(run_id, "run_id")
        require_identifier(account_hash, "account_hash")
        issued = require_utc(issued_at_utc, "issued_at_utc")
        expires = require_utc(expires_at_utc, "expires_at_utc")
        if expires <= issued:
            raise ValueError("arm token expiry must follow issue time")
        digest = token_digest(raw_token)
        with self._transaction() as connection:
            connection.execute(
                """
                INSERT INTO arm_tokens(
                    token_hash, run_id, account_hash, profile,
                    issued_at_utc, expires_at_utc, revoked_at_utc
                ) VALUES(?, ?, ?, ?, ?, ?, NULL)
                """,
                (
                    digest,
                    run_id,
                    account_hash,
                    profile,
                    _to_db_time(issued),
                    _to_db_time(expires),
                ),
            )

    def rotate_arm_token(
        self,
        current_raw_token: str,
        new_raw_token: str,
        *,
        run_id: str,
        account_hash: str,
        profile: str,
        rotated_at_utc: datetime,
        expires_at_utc: datetime,
        official_session_close_utc: datetime,
    ) -> AuditEvent:
        """Atomically revoke and replace one bounded same-session token.

        This is deliberately narrower than ``store_arm_token``: the prior
        capability must still be current, every authority binding is copied
        exactly, and the replacement cannot outlive either thirty minutes or
        the official regular-session close.  Raw token values never enter the
        audit trail.
        """

        require_identifier(run_id, "run_id")
        require_identifier(account_hash, "account_hash")
        require_identifier(profile, "profile")
        rotated = require_utc(rotated_at_utc, "rotated_at_utc")
        expires = require_utc(expires_at_utc, "expires_at_utc")
        session_close = require_utc(
            official_session_close_utc, "official_session_close_utc"
        )
        if not rotated < expires <= min(
            rotated + timedelta(minutes=30), session_close
        ):
            raise ValueError("rotated arm token exceeds its bounded session expiry")
        current_digest = token_digest(current_raw_token)
        new_digest = token_digest(new_raw_token)
        if secrets.compare_digest(current_digest, new_digest):
            raise ValueError("rotated arm token must use new entropy")
        details = {
            "account_hash": account_hash,
            "profile": profile,
            "expires_at_utc": expires,
            "official_session_close_utc": session_close,
            "rotation_scope": "same_run_account_profile_held_lease",
        }
        clean = redact_details(details)
        event_id = "ae_" + stable_digest(
            {
                "type": "autonomous_session_arm_rotated",
                "run": run_id,
                "at": rotated,
                "details": clean,
            },
            24,
        )
        event = AuditEvent(
            event_id,
            "autonomous_session_arm_rotated",
            run_id,
            rotated,
            clean,
        )
        with self._transaction() as connection:
            current = connection.execute(
                "SELECT * FROM arm_tokens WHERE token_hash=?",
                (current_digest,),
            ).fetchone()
            if (
                current is None
                or current["run_id"] != run_id
                or current["account_hash"] != account_hash
                or current["profile"] != profile
                or current["revoked_at_utc"] is not None
                or _from_db_time(current["issued_at_utc"]) > rotated
                or _from_db_time(current["expires_at_utc"]) <= rotated
            ):
                raise StorageError("current arm capability cannot be rotated")
            connection.execute(
                """
                INSERT INTO arm_tokens(
                    token_hash,run_id,account_hash,profile,
                    issued_at_utc,expires_at_utc,revoked_at_utc
                ) VALUES(?,?,?,?,?,?,NULL)
                """,
                (
                    new_digest,
                    run_id,
                    account_hash,
                    profile,
                    _to_db_time(rotated),
                    _to_db_time(expires),
                ),
            )
            changed = connection.execute(
                """
                UPDATE arm_tokens SET revoked_at_utc=?
                WHERE token_hash=? AND revoked_at_utc IS NULL
                """,
                (_to_db_time(rotated), current_digest),
            ).rowcount
            if changed != 1:
                raise StorageError("current arm capability rotation was fenced")
            connection.execute(
                """
                INSERT OR IGNORE INTO audit_events(
                    event_id,event_type,run_id,occurred_at_utc,details_json
                ) VALUES(?,?,?,?,?)
                """,
                (
                    event.event_id,
                    event.event_type,
                    event.run_id,
                    _to_db_time(event.occurred_at_utc),
                    canonical_json(clean),
                ),
            )
        return event

    def get_arm_token_record(self, raw_token: str) -> Mapping[str, Any] | None:
        row = self._fetchone(
            "SELECT * FROM arm_tokens WHERE token_hash = ?", (token_digest(raw_token),)
        )
        if row is None:
            return None
        return {
            "token_hash": row["token_hash"],
            "run_id": row["run_id"],
            "account_hash": row["account_hash"],
            "profile": row["profile"],
            "issued_at_utc": _from_db_time(row["issued_at_utc"]),
            "expires_at_utc": _from_db_time(row["expires_at_utc"]),
            "revoked_at_utc": (
                None
                if row["revoked_at_utc"] is None
                else _from_db_time(row["revoked_at_utc"])
            ),
        }

    def revoke_arm_token(
        self, raw_token: str, *, revoked_at_utc: datetime | None = None
    ) -> bool:
        revoked = require_utc(revoked_at_utc or utc_now(), "revoked_at_utc")
        with self._transaction() as connection:
            cursor = connection.execute(
                """
                UPDATE arm_tokens SET revoked_at_utc = ?
                WHERE token_hash = ? AND revoked_at_utc IS NULL
                """,
                (_to_db_time(revoked), token_digest(raw_token)),
            )
            return cursor.rowcount == 1

    # ---- freeze state -------------------------------------------------------

    def freeze(self, reason: str, *, now_utc: datetime | None = None) -> None:
        require_identifier(reason, "freeze reason")
        now = require_utc(now_utc or utc_now(), "now_utc")
        with self._transaction() as connection:
            connection.execute(
                "UPDATE system_state SET frozen = 1, reason = ?, updated_at_utc = ? WHERE singleton = 1",
                (reason, _to_db_time(now)),
            )

    def unfreeze(self, reason: str, *, now_utc: datetime | None = None) -> None:
        """Explicitly clear a freeze after a successful reconciliation decision."""

        require_identifier(reason, "unfreeze reason")
        now = require_utc(now_utc or utc_now(), "now_utc")
        with self._transaction() as connection:
            connection.execute(
                "UPDATE system_state SET frozen = 0, reason = NULL, updated_at_utc = ? WHERE singleton = 1",
                (_to_db_time(now),),
            )
        self.append_audit("execution_unfrozen", None, {"reason": reason}, occurred_at_utc=now)

    def unfreeze_if_reason(
        self,
        expected_freeze_reason: str,
        reason: str,
        *,
        now_utc: datetime | None = None,
    ) -> bool:
        """Atomically clear only the exact freeze reason that was verified."""

        require_identifier(expected_freeze_reason, "expected freeze reason")
        require_identifier(reason, "unfreeze reason")
        now = require_utc(now_utc or utc_now(), "now_utc")
        with self._transaction() as connection:
            cursor = connection.execute(
                """
                UPDATE system_state
                SET frozen = 0, reason = NULL, updated_at_utc = ?
                WHERE singleton = 1 AND frozen = 1 AND reason = ?
                """,
                (_to_db_time(now), expected_freeze_reason),
            )
            cleared = cursor.rowcount == 1
        if cleared:
            self.append_audit(
                "execution_unfrozen",
                None,
                {
                    "reason": reason,
                    "cleared_freeze_reason": expected_freeze_reason,
                },
                occurred_at_utc=now,
            )
        return cleared

    def unfreeze_if_state(
        self,
        expected_freeze_reason: str,
        expected_updated_at_utc: datetime,
        reason: str,
        *,
        now_utc: datetime | None = None,
    ) -> bool:
        """Atomically clear only the exact freeze snapshot that was verified."""

        require_identifier(expected_freeze_reason, "expected freeze reason")
        expected_updated = require_utc(
            expected_updated_at_utc, "expected_updated_at_utc"
        )
        require_identifier(reason, "unfreeze reason")
        now = require_utc(now_utc or utc_now(), "now_utc")
        with self._transaction() as connection:
            cursor = connection.execute(
                """
                UPDATE system_state
                SET frozen = 0, reason = NULL, updated_at_utc = ?
                WHERE singleton = 1
                  AND frozen = 1
                  AND reason = ?
                  AND updated_at_utc = ?
                """,
                (
                    _to_db_time(now),
                    expected_freeze_reason,
                    _to_db_time(expected_updated),
                ),
            )
            cleared = cursor.rowcount == 1
        if cleared:
            self.append_audit(
                "execution_unfrozen",
                None,
                {
                    "reason": reason,
                    "cleared_freeze_reason": expected_freeze_reason,
                    "cleared_freeze_updated_at_utc": expected_updated,
                },
                occurred_at_utc=now,
            )
        return cleared

    @property
    def is_frozen(self) -> bool:
        row = self._fetchone("SELECT frozen FROM system_state WHERE singleton = 1")
        return bool(row["frozen"])

    @property
    def freeze_reason(self) -> str | None:
        row = self._fetchone("SELECT reason FROM system_state WHERE singleton = 1")
        return row["reason"]

    @property
    def freeze_state(self) -> tuple[str | None, datetime]:
        """Return the reason and update instant from one durable snapshot."""

        row = self._fetchone(
            "SELECT frozen, reason, updated_at_utc FROM system_state WHERE singleton = 1"
        )
        reason = row["reason"] if bool(row["frozen"]) else None
        return reason, _from_db_time(row["updated_at_utc"])

    # ---- transactional intent and outbox -----------------------------------

    def register_percentage_execution_authority(
        self,
        authority: Mapping[str, Any],
        *,
        now_utc: datetime | None = None,
    ) -> bool:
        """Persist one immutable V8 sizing authority before intent creation."""

        authority_id, run_id, source_candidate_id, issued, expires, encoded = (
            self._validated_percentage_execution_authority(authority, now_utc=now_utc)
        )
        with self._transaction() as connection:
            return self._insert_percentage_execution_authority(
                connection,
                authority=authority,
                authority_id=authority_id,
                run_id=run_id,
                source_candidate_id=source_candidate_id,
                issued=issued,
                expires=expires,
                encoded=encoded,
            )

    def _validated_percentage_execution_authority(
        self,
        authority: Mapping[str, Any],
        *,
        now_utc: datetime | None,
    ) -> tuple[str, str, str, datetime, datetime, str]:
        required = {
            "schema_version",
            "authority_id",
            "run_id",
            "source_candidate_id",
            "source_candidate_sha256",
            "sized_candidate_sha256",
            "candidate_proof_id",
            "candidate_proof_sha256",
            "policy_sha256",
            "snapshot_sha256",
            "request_sha256",
            "decision_sha256",
            "approved_quantity",
            "approved_notional",
            "approved_stop_risk",
            "risk_equity",
            "risk_per_trade_pct",
            "drawdown_multiplier",
            "max_position_notional_pct",
            "buying_power_reserve_factor",
            "leverage_cap",
            "worst_case_entry_price",
            "risk_per_share",
            "issued_at_utc",
            "expires_at_utc",
            "authority_sha256",
        }
        if frozenset(authority) not in {
            frozenset(required),
            frozenset({*required, "controller_revision"}),
        }:
            raise StorageError("percentage execution authority schema is invalid")
        if authority.get("schema_version") != "percentage_execution_authority_v1":
            raise StorageError("percentage execution authority version is invalid")
        authority_id = require_identifier(
            authority.get("authority_id"), "percentage authority_id"
        )
        run_id = require_identifier(authority.get("run_id"), "percentage run_id")
        source_candidate_id = require_identifier(
            authority.get("source_candidate_id"), "percentage source_candidate_id"
        )
        if "controller_revision" in authority:
            controller_revision = authority.get("controller_revision")
            if (
                not isinstance(controller_revision, int)
                or isinstance(controller_revision, bool)
                or controller_revision < 0
            ):
                raise StorageError("percentage authority controller_revision is invalid")
        require_identifier(
            authority.get("candidate_proof_id"), "percentage candidate_proof_id"
        )
        for name in (
            "source_candidate_sha256",
            "sized_candidate_sha256",
            "candidate_proof_sha256",
            "policy_sha256",
            "snapshot_sha256",
            "request_sha256",
            "decision_sha256",
            "authority_sha256",
        ):
            value = authority.get(name)
            if (
                not isinstance(value, str)
                or len(value) != 64
                or any(character not in "0123456789abcdef" for character in value)
            ):
                raise StorageError(f"percentage authority {name} is invalid")
        for name in (
            "approved_quantity",
            "approved_notional",
            "approved_stop_risk",
            "risk_equity",
            "risk_per_trade_pct",
            "drawdown_multiplier",
            "max_position_notional_pct",
            "buying_power_reserve_factor",
            "leverage_cap",
            "worst_case_entry_price",
            "risk_per_share",
        ):
            finite_decimal(authority.get(name), name, positive=True)

        def timestamp(value: object, name: str) -> datetime:
            if isinstance(value, datetime):
                return require_utc(value, name)
            if not isinstance(value, str):
                raise StorageError(f"percentage authority {name} is invalid")
            try:
                return require_utc(datetime.fromisoformat(value), name)
            except ValueError:
                raise StorageError(
                    f"percentage authority {name} is invalid"
                ) from None

        issued = timestamp(authority.get("issued_at_utc"), "issued_at_utc")
        expires = timestamp(authority.get("expires_at_utc"), "expires_at_utc")
        now = require_utc(now_utc or utc_now(), "now_utc")
        if issued > now or expires <= now or expires <= issued:
            raise StorageError("percentage execution authority is outside its validity window")
        material = {
            key: value for key, value in authority.items() if key != "authority_sha256"
        }
        expected_hash = hashlib.sha256(
            canonical_json(material).encode("utf-8")
        ).hexdigest()
        if not secrets.compare_digest(
            str(authority["authority_sha256"]), expected_hash
        ):
            raise StorageError("percentage execution authority hash is invalid")
        encoded = canonical_json(authority)
        return authority_id, run_id, source_candidate_id, issued, expires, encoded

    @staticmethod
    def _insert_percentage_execution_authority(
        connection: sqlite3.Connection,
        *,
        authority: Mapping[str, Any],
        authority_id: str,
        run_id: str,
        source_candidate_id: str,
        issued: datetime,
        expires: datetime,
        encoded: str,
    ) -> bool:
        existing = connection.execute(
            "SELECT authority_json FROM percentage_execution_authorities_v1 "
            "WHERE authority_id=?",
            (authority_id,),
        ).fetchone()
        if existing is not None:
            if str(existing["authority_json"]) != encoded:
                raise IntentCollision(
                    "percentage authority ID already has different immutable data"
                )
            return False
        try:
            connection.execute(
                """
                INSERT INTO percentage_execution_authorities_v1(
                    authority_id,run_id,source_candidate_id,decision_sha256,
                    candidate_proof_sha256,authority_sha256,authority_json,
                    issued_at_utc,expires_at_utc,consumed_by_intent_id,consumed_at_utc
                ) VALUES(?,?,?,?,?,?,?,?,?,NULL,NULL)
                """,
                (
                    authority_id,
                    run_id,
                    source_candidate_id,
                    str(authority["decision_sha256"]),
                    str(authority["candidate_proof_sha256"]),
                    str(authority["authority_sha256"]),
                    encoded,
                    _to_db_time(issued),
                    _to_db_time(expires),
                ),
            )
        except sqlite3.IntegrityError as exc:
            raise IntentCollision(
                "percentage execution authority was already registered"
            ) from exc
        return True

    def percentage_execution_authority(
        self, authority_id: str
    ) -> Mapping[str, Any] | None:
        normalized = require_identifier(authority_id, "percentage authority_id")
        row = self._fetchone(
            "SELECT authority_json,consumed_by_intent_id,consumed_at_utc "
            "FROM percentage_execution_authorities_v1 WHERE authority_id=?",
            (normalized,),
        )
        if row is None:
            return None
        return {
            **json.loads(str(row["authority_json"])),
            "consumed_by_intent_id": row["consumed_by_intent_id"],
            "consumed_at_utc": row["consumed_at_utc"],
        }

    def persist_intent(
        self,
        intent: OrderIntent,
        decision: RiskDecision,
        candidate: TradeCandidate,
        *,
        approval_expires_at_utc: datetime,
        approval_snapshot: Mapping[str, Any],
        percentage_authority_id: str | None = None,
        percentage_authority: Mapping[str, Any] | None = None,
        required_lease_name: str | None = None,
        required_lease_owner_id: str | None = None,
        required_lease_acquisition_token: str | None = None,
        required_lease_now_utc: datetime | None = None,
        required_lease_clock: Callable[[], datetime] | None = None,
        write_audit: bool = True,
        now_utc: datetime | None = None,
    ) -> bool:
        if not decision.approved or decision.decision_id != intent.risk_decision_id:
            raise ValueError("persist_intent requires its approved risk decision")
        if candidate.stable_id != intent.candidate_id or candidate.run_id != intent.run_id:
            raise ValueError("persist_intent candidate does not match the order intent")
        now = require_utc(now_utc or utc_now(), "now_utc")
        approval_expires = require_utc(
            approval_expires_at_utc, "approval_expires_at_utc"
        )
        if approval_expires <= now:
            raise ValueError("approval must still be valid when it is persisted")
        payload_json = canonical_json(intent.to_dict())
        candidate_json = canonical_json(candidate.to_dict())
        approval_snapshot_json = canonical_json(redact_details(approval_snapshot))
        prepared_authority: tuple[str, str, str, datetime, datetime, str] | None = None
        if percentage_authority is not None:
            prepared_authority = self._validated_percentage_execution_authority(
                percentage_authority,
                now_utc=now,
            )
            if percentage_authority_id != prepared_authority[0]:
                raise ValueError("percentage authority ID differs from its authority")
            if "controller_revision" not in percentage_authority:
                raise ValueError("atomic percentage authority requires controller revision")
        lease_parameters = (
            required_lease_name,
            required_lease_owner_id,
            required_lease_acquisition_token,
        )
        if any(item is not None for item in lease_parameters):
            if not all(item is not None for item in lease_parameters):
                raise ValueError("required lease binding is incomplete")
            if (required_lease_now_utc is None) == (required_lease_clock is None):
                raise ValueError("required lease clock binding is invalid")
            assert required_lease_acquisition_token is not None
            required_lease_acquisition_token = _require_lease_acquisition_token(
                required_lease_acquisition_token
            )
            if required_lease_now_utc is not None:
                required_lease_now_utc = require_utc(
                    required_lease_now_utc, "required_lease_now_utc"
                )
        elif required_lease_now_utc is not None or required_lease_clock is not None:
            raise ValueError("required lease binding is incomplete")
        risk_json = canonical_json(
            {
                "decision_id": decision.decision_id,
                "candidate_id": decision.candidate_id,
                "approved": decision.approved,
                "reason_codes": decision.reason_codes,
                "profile": decision.profile.value,
                "policy_hash": decision.policy_hash,
                "decided_at_utc": decision.decided_at_utc,
                "approved_notional": decision.approved_notional,
                "approved_quantity": decision.approved_quantity,
            }
        )
        authority_transaction = required_lease_name is not None
        with self._transaction(
            lock_wait_seconds=0.25 if authority_transaction else None,
            sqlite_busy_timeout_ms=250 if authority_transaction else None,
        ) as connection:
            if required_lease_name is not None:
                transaction_now = require_utc(
                    required_lease_clock()
                    if required_lease_clock is not None
                    else required_lease_now_utc,
                    "required lease transaction time",
                )
                if transaction_now < now:
                    raise StorageError("required lease clock regressed")
                now = transaction_now
                if approval_expires <= now:
                    raise StorageError("approval expired before persistence")
                frozen = connection.execute(
                    "SELECT frozen FROM system_state WHERE singleton=1"
                ).fetchone()
                if (
                    frozen is None
                    or (
                        intent.purpose is OrderPurpose.ENTRY
                        and bool(frozen["frozen"])
                    )
                ):
                    raise StorageError("new-entry persistence is frozen")
                assert required_lease_owner_id is not None
                assert required_lease_acquisition_token is not None
                self._require_exact_lease(
                    connection,
                    name=required_lease_name,
                    owner_id=required_lease_owner_id,
                    acquisition_token=required_lease_acquisition_token,
                    now_utc=now,
                )
            if prepared_authority is not None:
                self._insert_percentage_execution_authority(
                    connection,
                    authority=percentage_authority,
                    authority_id=prepared_authority[0],
                    run_id=prepared_authority[1],
                    source_candidate_id=prepared_authority[2],
                    issued=prepared_authority[3],
                    expires=prepared_authority[4],
                    encoded=prepared_authority[5],
                )
            existing = connection.execute(
                """
                SELECT payload_json, candidate_json, risk_json,
                       approval_snapshot_json, approval_expires_at_utc,
                       lease_acquisition_token
                FROM order_intents WHERE intent_id = ?
                """,
                (intent.intent_id,),
            ).fetchone()
            if existing is not None:
                if (
                    existing["payload_json"] != payload_json
                    or existing["candidate_json"] != candidate_json
                    or existing["risk_json"] != risk_json
                    or existing["approval_snapshot_json"] != approval_snapshot_json
                    or existing["approval_expires_at_utc"] != _to_db_time(approval_expires)
                    or existing["lease_acquisition_token"]
                    != required_lease_acquisition_token
                ):
                    raise IntentCollision("intent ID already exists with different immutable data")
                if percentage_authority_id is not None:
                    authority_row = connection.execute(
                        "SELECT consumed_by_intent_id FROM percentage_execution_authorities_v1 "
                        "WHERE authority_id=?",
                        (percentage_authority_id,),
                    ).fetchone()
                    if (
                        authority_row is None
                        or authority_row["consumed_by_intent_id"] != intent.intent_id
                    ):
                        raise IntentCollision(
                            "intent does not own the percentage execution authority"
                        )
                return False
            client_collision = connection.execute(
                "SELECT intent_id FROM order_intents WHERE client_order_id = ?",
                (intent.client_order_id,),
            ).fetchone()
            if client_collision is not None:
                raise IntentCollision("client order ID already maps to a different intent")
            candidate_collision = connection.execute(
                """
                SELECT intent_id FROM order_intents
                WHERE run_id = ? AND candidate_id = ? AND purpose = ?
                """,
                (intent.run_id, intent.candidate_id, intent.purpose.value),
            ).fetchone()
            if candidate_collision is not None:
                raise IntentCollision(
                    "candidate already has a durable intent for this run and purpose"
                )
            if intent.purpose is OrderPurpose.ENTRY:
                pending_values = tuple(state.value for state in _PENDING_ENTRY_STATES)
                pending = connection.execute(
                    """
                    SELECT intent_id FROM order_intents
                    WHERE symbol = ? AND purpose = ?
                      AND state IN ("""
                    + ",".join("?" for _ in pending_values)
                    + ") LIMIT 1",
                    (intent.symbol, OrderPurpose.ENTRY.value, *pending_values),
                ).fetchone()
                if pending is not None:
                    raise IntentCollision(
                        "symbol already has a pending durable entry intent"
                    )
            elif intent.purpose is OrderPurpose.EXIT:
                if intent.quantity is None:
                    raise IntentCollision("exit reservation requires an exact quantity")
                pending_values = tuple(state.value for state in _PENDING_EXIT_STATES)
                pending_rows = connection.execute(
                    """
                    SELECT intent_id, payload_json FROM order_intents
                    WHERE run_id = ? AND symbol = ? AND purpose = ?
                      AND state IN ("""
                    + ",".join("?" for _ in pending_values)
                    + ")",
                    (
                        intent.run_id,
                        intent.symbol,
                        OrderPurpose.EXIT.value,
                        *pending_values,
                    ),
                ).fetchall()
                reserved_quantity = sum(
                    (
                        Decimal(str(json.loads(row["payload_json"])["quantity"]))
                        for row in pending_rows
                    ),
                    Decimal("0"),
                )
                fill_rows = connection.execute(
                    """
                    SELECT side, quantity FROM owned_fills
                    WHERE run_id = ? AND symbol = ? AND busted = 0
                    """,
                    (intent.run_id, intent.symbol),
                ).fetchall()
                owned_quantity = sum(
                    (
                        Decimal(row["quantity"])
                        if OrderSide(row["side"]) is OrderSide.BUY
                        else -Decimal(row["quantity"])
                        for row in fill_rows
                    ),
                    Decimal("0"),
                )
                if reserved_quantity + intent.quantity > owned_quantity:
                    raise IntentCollision(
                        "pending exits exceed the proven owned quantity"
                    )
                if pending_rows:
                    raise IntentCollision(
                        "run and symbol already have a pending exit reservation"
                    )
            if percentage_authority_id is not None:
                authority_row = connection.execute(
                    "SELECT authority_json,expires_at_utc,consumed_by_intent_id "
                    "FROM percentage_execution_authorities_v1 WHERE authority_id=?",
                    (percentage_authority_id,),
                ).fetchone()
                if authority_row is None:
                    raise IntentCollision("percentage execution authority is absent")
                authority = json.loads(str(authority_row["authority_json"]))
                binding = approval_snapshot.get("percentage_execution_authority")
                sized_sha256 = hashlib.sha256(
                    canonical_json(candidate.to_dict()).encode("utf-8")
                ).hexdigest()
                authority_material = {
                    key: value
                    for key, value in authority.items()
                    if key != "authority_sha256"
                }
                authority_hash_valid = secrets.compare_digest(
                    str(authority.get("authority_sha256", "")),
                    hashlib.sha256(
                        canonical_json(authority_material).encode("utf-8")
                    ).hexdigest(),
                )
                bound_hash_names = (
                    "source_candidate_sha256",
                    "sized_candidate_sha256",
                    "candidate_proof_sha256",
                    "policy_sha256",
                    "snapshot_sha256",
                    "request_sha256",
                    "decision_sha256",
                    "controller_revision",
                )
                try:
                    authority_quantity = Decimal(
                        str(authority.get("approved_quantity"))
                    )
                    if not authority_quantity.is_finite() or authority_quantity <= 0:
                        raise ValueError("invalid authority quantity")
                except (ArithmeticError, TypeError, ValueError):
                    raise IntentCollision(
                        "percentage execution authority has an invalid quantity"
                    ) from None
                if (
                    intent.purpose is not OrderPurpose.ENTRY
                    or authority_row["consumed_by_intent_id"] is not None
                    or _from_db_time(str(authority_row["expires_at_utc"])) <= now
                    or not isinstance(binding, Mapping)
                    or not authority_hash_valid
                    or binding.get("authority_id") != percentage_authority_id
                    or binding.get("authority_sha256")
                    != authority.get("authority_sha256")
                    or any(
                        binding.get(name) != authority.get(name)
                        for name in bound_hash_names
                    )
                    or authority.get("run_id") != intent.run_id
                    or authority.get("source_candidate_id") != intent.candidate_id
                    or authority.get("sized_candidate_sha256") != sized_sha256
                    or authority.get("policy_sha256") != decision.policy_hash
                    or authority_quantity != intent.quantity
                    or decision.approved_quantity != intent.quantity
                ):
                    raise IntentCollision(
                        "percentage execution authority does not match the intent"
                    )
                changed = connection.execute(
                    "UPDATE percentage_execution_authorities_v1 "
                    "SET consumed_by_intent_id=?,consumed_at_utc=? "
                    "WHERE authority_id=? AND consumed_by_intent_id IS NULL",
                    (intent.intent_id, _to_db_time(now), percentage_authority_id),
                ).rowcount
                if changed != 1:
                    raise IntentCollision(
                        "percentage execution authority was already consumed"
                    )
            try:
                connection.execute(
                    """
                    INSERT INTO order_intents(
                        intent_id, client_order_id, run_id, candidate_id, symbol,
                        purpose, payload_json,
                        candidate_json, risk_json, approval_snapshot_json,
                        approval_expires_at_utc, lease_acquisition_token,
                        state, submission_attempts, broker_order_id, last_error_code,
                        created_at_utc, updated_at_utc
                    ) VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, NULL, NULL, ?, ?)
                    """,
                    (
                        intent.intent_id,
                        intent.client_order_id,
                        intent.run_id,
                        intent.candidate_id,
                        intent.symbol,
                        intent.purpose.value,
                        payload_json,
                        candidate_json,
                        risk_json,
                        approval_snapshot_json,
                        _to_db_time(approval_expires),
                        required_lease_acquisition_token,
                        OrderState.PERSISTED.value,
                        _to_db_time(intent.created_at_utc),
                        _to_db_time(now),
                    ),
                )
            except sqlite3.IntegrityError as exc:
                raise IntentCollision(
                    "durable intent uniqueness constraint rejected the insert"
                ) from exc
            connection.execute(
                """
                INSERT INTO outbox(intent_id, status, available_at_utc, claimed_by, claim_expires_at_utc)
                VALUES(?, 'ready', ?, NULL, NULL)
                """,
                (intent.intent_id, _to_db_time(now)),
            )
            event_id = "oe_" + stable_digest(
                {"intent": intent.intent_id, "state": "persisted", "at": now}, 24
            )
            connection.execute(
                """
                INSERT INTO order_events(
                    event_id, intent_id, from_state, to_state, source,
                    occurred_at_utc, payload_json
                ) VALUES(?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    event_id,
                    intent.intent_id,
                    OrderState.RISK_APPROVED.value,
                    OrderState.PERSISTED.value,
                    "outbox",
                    _to_db_time(now),
                    "{}",
                ),
            )
        if write_audit:
            self.append_audit(
                "intent_persisted",
                intent.run_id,
                {
                    "intent_id": intent.intent_id,
                    "client_order_id": intent.client_order_id,
                    "symbol": intent.symbol,
                    "risk_decision_id": decision.decision_id,
                },
                occurred_at_utc=now,
            )
        return True

    def get_intent(self, intent_id: str) -> StoredIntent | None:
        row = self._fetchone("SELECT * FROM order_intents WHERE intent_id = ?", (intent_id,))
        return None if row is None else self._stored_intent_from_row(row)

    def get_intent_by_client_order_id(self, client_order_id: str) -> StoredIntent | None:
        row = self._fetchone(
            "SELECT * FROM order_intents WHERE client_order_id = ?", (client_order_id,)
        )
        return None if row is None else self._stored_intent_from_row(row)

    def list_intents(
        self,
        *,
        run_id: str | None = None,
        states: Iterable[OrderState] | None = None,
    ) -> tuple[StoredIntent, ...]:
        clauses: list[str] = []
        parameters: list[Any] = []
        if run_id is not None:
            clauses.append("run_id = ?")
            parameters.append(run_id)
        state_values = tuple(OrderState(item).value for item in states or ())
        if state_values:
            clauses.append("state IN (" + ",".join("?" for _ in state_values) + ")")
            parameters.extend(state_values)
        where = " WHERE " + " AND ".join(clauses) if clauses else ""
        rows = self._fetchall(
            "SELECT * FROM order_intents" + where + " ORDER BY created_at_utc, intent_id",
            parameters,
        )
        return tuple(self._stored_intent_from_row(row) for row in rows)

    def dispatch_uniqueness_ok(self, intent_id: str) -> bool:
        """Prove uniqueness from durable state, excluding the intent itself."""

        row = self._fetchone(
            """
            SELECT run_id, candidate_id, purpose, symbol
            FROM order_intents WHERE intent_id = ?
            """,
            (intent_id,),
        )
        if row is None:
            return False
        duplicate = self._fetchone(
            """
            SELECT intent_id FROM order_intents
            WHERE run_id = ? AND candidate_id = ? AND purpose = ?
              AND intent_id <> ?
            LIMIT 1
            """,
            (row["run_id"], row["candidate_id"], row["purpose"], intent_id),
        )
        if duplicate is not None:
            return False
        if row["purpose"] == OrderPurpose.EXIT.value:
            reservations = tuple(
                stored
                for stored in self.list_intents(
                    run_id=row["run_id"],
                    states=_PENDING_EXIT_STATES,
                )
                if stored.intent.purpose is OrderPurpose.EXIT
                and stored.intent.symbol == row["symbol"]
            )
            if (
                len(reservations) != 1
                or reservations[0].intent.intent_id != intent_id
            ):
                return False
            reserved_quantity = sum(
                (
                    stored.intent.quantity or Decimal("0")
                    for stored in reservations
                ),
                Decimal("0"),
            )
            return reserved_quantity <= self.owned_quantity(
                row["run_id"], row["symbol"]
            )
        if row["purpose"] != OrderPurpose.ENTRY.value:
            return True
        pending_values = tuple(state.value for state in _PENDING_ENTRY_STATES)
        pending = self._fetchone(
            """
            SELECT intent_id FROM order_intents
            WHERE symbol = ? AND purpose = ? AND intent_id <> ?
              AND state IN ("""
            + ",".join("?" for _ in pending_values)
            + ") LIMIT 1",
            (row["symbol"], OrderPurpose.ENTRY.value, intent_id, *pending_values),
        )
        return pending is None

    def submissions_today(self, *, now_utc: datetime) -> int:
        now = require_utc(now_utc, "now_utc")
        day_start = now.replace(hour=0, minute=0, second=0, microsecond=0)
        day_end = day_start + timedelta(days=1)
        row = self._fetchone(
            """
            SELECT COUNT(*) AS submission_count
            FROM order_events
            WHERE to_state = ?
              AND occurred_at_utc >= ? AND occurred_at_utc < ?
            """,
            (
                OrderState.SUBMITTING.value,
                _to_db_time(day_start),
                _to_db_time(day_end),
            ),
        )
        return int(row["submission_count"])

    def claim_next_intent(
        self,
        owner_id: str,
        *,
        now_utc: datetime | None = None,
        claim_ttl: timedelta = timedelta(seconds=30),
    ) -> StoredIntent | None:
        require_identifier(owner_id, "owner_id")
        now = require_utc(now_utc or utc_now(), "now_utc")
        with self._transaction() as connection:
            row = connection.execute(
                """
                SELECT oi.* FROM order_intents oi
                JOIN outbox ob ON ob.intent_id = oi.intent_id
                WHERE ob.available_at_utc <= ?
                  AND (ob.status = 'ready'
                       OR (ob.status = 'claimed' AND ob.claim_expires_at_utc <= ?))
                ORDER BY ob.available_at_utc, oi.created_at_utc
                LIMIT 1
                """,
                (_to_db_time(now), _to_db_time(now)),
            ).fetchone()
            if row is None:
                return None
            connection.execute(
                """
                UPDATE outbox SET status = 'claimed', claimed_by = ?, claim_expires_at_utc = ?
                WHERE intent_id = ?
                """,
                (owner_id, _to_db_time(now + claim_ttl), row["intent_id"]),
            )
            return self._stored_intent_from_row(row)

    def mark_outbox_ready(
        self, intent_id: str, *, now_utc: datetime | None = None
    ) -> None:
        now = require_utc(now_utc or utc_now(), "now_utc")
        with self._transaction() as connection:
            connection.execute(
                """
                UPDATE outbox SET status = 'ready', available_at_utc = ?,
                    claimed_by = NULL, claim_expires_at_utc = NULL
                WHERE intent_id = ?
                """,
                (_to_db_time(now), intent_id),
            )

    def _issue_dispatch_proof(
        self,
        intent_id: str,
        *,
        action: str,
        now_utc: datetime,
        required_lease_name: str,
        required_lease_owner_id: str,
        required_lease_acquisition_token: str,
        clock: Callable[[], datetime] = utc_now,
        ttl: timedelta | None = None,
        valid_until_utc: datetime | None = None,
    ) -> str:
        """Issue a one-use mutation proof after an executor-owned transition."""

        if action not in {"submit", "cancel"}:
            raise ValueError("dispatch proof action is invalid")
        ttl = timedelta(seconds=35 if action == "cancel" else 5) if ttl is None else ttl
        lower_bound = require_utc(now_utc, "now_utc")
        require_identifier(required_lease_name, "lease name")
        require_identifier(required_lease_owner_id, "lease owner_id")
        acquisition_token = _require_lease_acquisition_token(
            required_lease_acquisition_token
        )
        if ttl <= timedelta(0) or ttl > timedelta(seconds=40):
            raise ValueError("dispatch proof TTL must be positive and at most forty seconds")
        caller_cutoff = (
            None
            if valid_until_utc is None
            else require_utc(valid_until_utc, "valid_until_utc")
        )
        if caller_cutoff is not None and lower_bound >= caller_cutoff:
            raise DispatchProofError("dispatch proof validity window has expired")
        required_state = (
            OrderState.SUBMITTING if action == "submit" else OrderState.CANCEL_PENDING
        )
        raw_proof = secrets.token_urlsafe(32)
        proof_hash = token_digest(raw_proof)
        with self._transaction() as connection:
            now = require_utc(clock(), "dispatch proof issuance time")
            if now < lower_bound:
                raise DispatchProofError("dispatch proof issuance clock regressed")
            self._require_exact_lease(
                connection,
                name=required_lease_name,
                owner_id=required_lease_owner_id,
                acquisition_token=acquisition_token,
                now_utc=now,
            )
            row = connection.execute(
                """
                SELECT state, submission_attempts, approval_expires_at_utc
                FROM order_intents
                WHERE intent_id = ?
                """,
                (intent_id,),
            ).fetchone()
            if row is None or OrderState(row["state"]) is not required_state:
                raise DispatchProofError(
                    "intent is not in the required durable mutation state"
                )
            if action == "submit" and int(row["submission_attempts"]) < 1:
                raise DispatchProofError("submission attempt was not durably recorded")
            approval_cutoff = _from_db_time(row["approval_expires_at_utc"])
            durable_cutoff = (
                approval_cutoff if action == "submit" else now + ttl
            )
            proof_cutoff = min(
                now + ttl,
                durable_cutoff,
                caller_cutoff or durable_cutoff,
            )
            if now >= proof_cutoff:
                raise DispatchProofError("durable dispatch approval has expired")
            live_prior = connection.execute(
                """
                SELECT 1 FROM dispatch_proofs
                WHERE intent_id = ? AND action = ?
                  AND consumed_at_utc IS NULL AND expires_at_utc > ?
                LIMIT 1
                """,
                (intent_id, action, _to_db_time(now)),
            ).fetchone()
            if live_prior is not None:
                raise DispatchProofError("a live dispatch proof already exists")
            connection.execute(
                """
                INSERT INTO dispatch_proofs(
                    proof_hash, intent_id, action, issued_at_utc,
                    expires_at_utc, lease_acquisition_token, consumed_at_utc
                ) VALUES(?, ?, ?, ?, ?, ?, NULL)
                """,
                (
                    proof_hash,
                    intent_id,
                    action,
                    _to_db_time(now),
                    _to_db_time(proof_cutoff),
                    acquisition_token,
                ),
            )
        return raw_proof

    def _reserve_entry_submit_dispatch(
        self,
        intent_id: str,
        *,
        controller_revision: int,
        required_lease_name: str,
        required_lease_owner_id: str,
        required_lease_acquisition_token: str,
        now_utc: datetime | None = None,
        clock: Callable[[], datetime] | None = None,
        valid_until_utc: datetime,
        ttl: timedelta = timedelta(seconds=2),
    ) -> str:
        """Atomically reserve one autonomous ENTRY dispatch and issue its proof.

        Under the controller fence, this transaction's commit is the authority
        linearization point. Final proof consumption independently rechecks
        exact lease, freeze, state, expiry, and one-use immediately before SDK.
        """

        require_identifier(intent_id, "intent_id")
        if (
            not isinstance(controller_revision, int)
            or isinstance(controller_revision, bool)
            or controller_revision < 0
        ):
            raise DispatchProofError("controller revision binding is invalid")
        lower_bound = require_utc(now_utc, "now_utc") if now_utc is not None else None
        acquisition_token = _require_lease_acquisition_token(
            required_lease_acquisition_token
        )
        valid_until = require_utc(valid_until_utc, "valid_until_utc")
        if ttl <= timedelta(0) or ttl > timedelta(seconds=2):
            raise ValueError("entry dispatch proof TTL must be at most two seconds")
        raw_proof = secrets.token_urlsafe(32)
        proof_hash = token_digest(raw_proof)
        with self._transaction(
            lock_wait_seconds=0.25,
            sqlite_busy_timeout_ms=250,
        ) as connection:
            now = require_utc(
                clock() if clock is not None else lower_bound or utc_now(),
                "dispatch reservation time",
            )
            if lower_bound is not None and now < lower_bound:
                raise DispatchProofError("dispatch reservation clock regressed")
            frozen = connection.execute(
                "SELECT frozen FROM system_state WHERE singleton=1"
            ).fetchone()
            if frozen is None or bool(frozen["frozen"]):
                raise DispatchProofError("new-entry dispatch is frozen")
            self._require_exact_lease(
                connection,
                name=required_lease_name,
                owner_id=required_lease_owner_id,
                acquisition_token=acquisition_token,
                now_utc=now,
            )
            row = connection.execute(
                """
                SELECT state,purpose,submission_attempts,approval_snapshot_json,
                       approval_expires_at_utc,lease_acquisition_token
                FROM order_intents WHERE intent_id=?
                """,
                (intent_id,),
            ).fetchone()
            if (
                row is None
                or OrderState(str(row["state"])) is not OrderState.PERSISTED
                or OrderPurpose(str(row["purpose"])) is not OrderPurpose.ENTRY
                or int(row["submission_attempts"]) != 0
                or row["lease_acquisition_token"] != acquisition_token
            ):
                raise DispatchProofError("entry intent is not dispatch-reservable")
            snapshot = json.loads(str(row["approval_snapshot_json"]))
            binding = snapshot.get("percentage_execution_authority")
            if (
                not isinstance(binding, Mapping)
                or binding.get("controller_revision") != controller_revision
            ):
                raise DispatchProofError("entry controller revision binding changed")
            approval_cutoff = _from_db_time(str(row["approval_expires_at_utc"]))
            proof_cutoff = min(now + ttl, approval_cutoff, valid_until)
            if now >= proof_cutoff:
                raise DispatchProofError("durable entry dispatch approval has expired")
            connection.execute(
                """
                UPDATE order_intents SET state=?, submission_attempts=submission_attempts+1,
                    last_error_code=NULL, updated_at_utc=? WHERE intent_id=?
                """,
                (OrderState.SUBMITTING.value, _to_db_time(now), intent_id),
            )
            connection.execute(
                """
                UPDATE outbox SET status='claimed', claimed_by=NULL,
                    claim_expires_at_utc=NULL WHERE intent_id=?
                """,
                (intent_id,),
            )
            event_id = "oe_" + stable_digest(
                {
                    "intent": intent_id,
                    "from": OrderState.PERSISTED.value,
                    "to": OrderState.SUBMITTING.value,
                    "source": "autonomous_entry_dispatch_reservation",
                    "at": now,
                    "payload": {},
                },
                24,
            )
            connection.execute(
                """
                INSERT INTO order_events(event_id,intent_id,from_state,to_state,source,
                    occurred_at_utc,payload_json) VALUES(?,?,?,?,?,?,?)
                """,
                (
                    event_id,
                    intent_id,
                    OrderState.PERSISTED.value,
                    OrderState.SUBMITTING.value,
                    "autonomous_entry_dispatch_reservation",
                    _to_db_time(now),
                    canonical_json({}),
                ),
            )
            connection.execute(
                """
                UPDATE dispatch_proofs SET consumed_at_utc=?
                WHERE intent_id=? AND action='submit' AND consumed_at_utc IS NULL
                """,
                (_to_db_time(now), intent_id),
            )
            connection.execute(
                """
                INSERT INTO dispatch_proofs(proof_hash,intent_id,action,issued_at_utc,
                    expires_at_utc,lease_acquisition_token,consumed_at_utc)
                VALUES(?,?,'submit',?,?,?,NULL)
                """,
                (
                    proof_hash,
                    intent_id,
                    _to_db_time(now),
                    _to_db_time(proof_cutoff),
                    acquisition_token,
                ),
            )
        return raw_proof

    def _consume_dispatch_proof(
        self,
        raw_proof: str,
        *,
        intent_id: str,
        action: str,
        now_utc: datetime | None = None,
        clock: Callable[[], datetime] = utc_now,
        required_lease_name: str,
        required_lease_owner_id: str,
        required_lease_acquisition_token: str,
        require_unfrozen_entry: bool = False,
    ) -> bool:
        """Atomically consume a state/action/TTL-bound mutation proof."""

        if action not in {"submit", "cancel"}:
            return False
        if not isinstance(raw_proof, str) or not raw_proof:
            return False
        try:
            acquisition_token = _require_lease_acquisition_token(
                required_lease_acquisition_token
            )
        except ValueError:
            return False
        required_state = (
            OrderState.SUBMITTING if action == "submit" else OrderState.CANCEL_PENDING
        )
        with self._transaction(
            lock_wait_seconds=0.25,
            sqlite_busy_timeout_ms=250,
        ) as connection:
            now = require_utc(
                now_utc if now_utc is not None else clock(),
                "dispatch proof observed time",
            )
            try:
                self._require_exact_lease(
                    connection,
                    name=required_lease_name,
                    owner_id=required_lease_owner_id,
                    acquisition_token=acquisition_token,
                    now_utc=now,
                )
            except (LeaseLost, ValueError):
                return False
            if require_unfrozen_entry:
                frozen = connection.execute(
                    "SELECT frozen FROM system_state WHERE singleton=1"
                ).fetchone()
                if frozen is None or bool(frozen["frozen"]):
                    return False
            state_row = connection.execute(
                "SELECT state,purpose FROM order_intents WHERE intent_id = ?",
                (intent_id,),
            ).fetchone()
            if state_row is None or OrderState(state_row["state"]) is not required_state:
                return False
            if require_unfrozen_entry and OrderPurpose(state_row["purpose"]) is not OrderPurpose.ENTRY:
                return False
            cursor = connection.execute(
                """
                UPDATE dispatch_proofs SET consumed_at_utc = ?
                WHERE proof_hash = ? AND intent_id = ? AND action = ?
                  AND consumed_at_utc IS NULL
                  AND lease_acquisition_token = ?
                  AND issued_at_utc <= ? AND expires_at_utc > ?
                """,
                (
                    _to_db_time(now),
                    token_digest(raw_proof),
                    intent_id,
                    action,
                    acquisition_token,
                    _to_db_time(now),
                    _to_db_time(now),
                ),
            )
            return cursor.rowcount == 1

    def _latest_dispatch_proof_status(
        self, intent_id: str, *, action: str
    ) -> Mapping[str, Any] | None:
        if action not in {"submit", "cancel"}:
            raise ValueError("dispatch proof action is invalid")
        row = self._fetchone(
            """
            SELECT issued_at_utc,expires_at_utc,consumed_at_utc,
                   (SELECT COUNT(*) FROM dispatch_proofs
                    WHERE intent_id=? AND action=?) AS proof_count,
                   (SELECT COUNT(*) FROM dispatch_proofs
                    WHERE intent_id=? AND action=?
                      AND consumed_at_utc IS NOT NULL) AS consumed_count
            FROM dispatch_proofs WHERE intent_id=? AND action=?
            ORDER BY issued_at_utc DESC,rowid DESC LIMIT 1
            """,
            (intent_id, action, intent_id, action, intent_id, action),
        )
        if row is None:
            return None
        return {
            "issued_at_utc": _from_db_time(str(row["issued_at_utc"])),
            "expires_at_utc": _from_db_time(str(row["expires_at_utc"])),
            "consumed_at_utc": (
                None
                if row["consumed_at_utc"] is None
                else _from_db_time(str(row["consumed_at_utc"]))
            ),
            "proof_count": int(row["proof_count"]),
            "consumed_count": int(row["consumed_count"]),
        }

    def _renew_emergency_exit_retry_authority(
        self,
        intent_id: str,
        *,
        required_lease_name: str,
        required_lease_owner_id: str,
        required_lease_acquisition_token: str,
        observed_not_before_utc: datetime,
        clock: Callable[[], datetime] = utc_now,
        ttl: timedelta = timedelta(seconds=15),
    ) -> datetime:
        """Durably authorize one bounded retry of an exact absent owner exit."""

        lower_bound = require_utc(
            observed_not_before_utc,
            "observed_not_before_utc",
        )
        if ttl <= timedelta(0) or ttl > timedelta(seconds=15):
            raise ValueError("emergency exit retry TTL is invalid")
        with self._transaction() as connection:
            now = require_utc(clock(), "emergency exit retry observed time")
            if now < lower_bound:
                raise StorageError("emergency exit retry clock regressed")
            self._require_exact_lease(
                connection,
                name=required_lease_name,
                owner_id=required_lease_owner_id,
                acquisition_token=required_lease_acquisition_token,
                now_utc=now,
            )
            row = connection.execute(
                """
                SELECT run_id,client_order_id,purpose,state,submission_attempts,
                       broker_order_id,approval_snapshot_json,
                       approval_expires_at_utc,lease_acquisition_token
                FROM order_intents WHERE intent_id=?
                """,
                (intent_id,),
            ).fetchone()
            if row is None:
                raise StorageError("unknown intent")
            snapshot = json.loads(str(row["approval_snapshot_json"]))
            prior_deadline = _from_db_time(str(row["approval_expires_at_utc"]))
            proof_shape = connection.execute(
                """
                SELECT COUNT(*) AS proof_count,
                       SUM(CASE WHEN consumed_at_utc IS NOT NULL THEN 1 ELSE 0 END)
                           AS consumed_count
                FROM dispatch_proofs WHERE intent_id=? AND action='submit'
                """,
                (intent_id,),
            ).fetchone()
            if (
                OrderPurpose(row["purpose"]) is not OrderPurpose.EXIT
                or OrderState(row["state"]) is not OrderState.SUBMIT_UNKNOWN
                or int(row["submission_attempts"]) != 1
                or row["broker_order_id"] is not None
                or not isinstance(snapshot, dict)
                or snapshot.get("emergency_cleanup") is not True
                or "emergency_cleanup_retry_authority" in snapshot
                or now < prior_deadline
                or proof_shape is None
                or int(proof_shape["proof_count"]) != 1
                or int(proof_shape["consumed_count"] or 0) != 1
            ):
                raise StorageError("emergency exit retry authority is unavailable")
            deadline = now + ttl
            retry_authority = {
                "schema_version": "emergency_cleanup_retry_v1",
                "issued_at_utc": now,
                "expires_at_utc": deadline,
                "submission_attempt": 2,
            }
            snapshot["cleanup_deadline_at_utc"] = deadline
            snapshot["emergency_cleanup_retry_authority"] = retry_authority
            changed = connection.execute(
                """
                UPDATE order_intents
                SET approval_snapshot_json=?,approval_expires_at_utc=?,
                    lease_acquisition_token=?,updated_at_utc=?
                WHERE intent_id=? AND purpose=? AND state=?
                  AND submission_attempts=1 AND broker_order_id IS NULL
                """,
                (
                    canonical_json(redact_details(snapshot)),
                    _to_db_time(deadline),
                    required_lease_acquisition_token,
                    _to_db_time(now),
                    intent_id,
                    OrderPurpose.EXIT.value,
                    OrderState.SUBMIT_UNKNOWN.value,
                ),
            ).rowcount
            if changed != 1:
                raise StorageError("emergency exit retry authority changed concurrently")
            details = redact_details(
                {
                    "intent_id": intent_id,
                    "client_order_id": str(row["client_order_id"]),
                    "prior_deadline_at_utc": prior_deadline,
                    "renewed_deadline_at_utc": deadline,
                    "submission_attempt": 2,
                    "broker_order_confirmed_absent": True,
                    "broker_mutations": 0,
                }
            )
            event_id = "ae_" + stable_digest(
                {
                    "type": "emergency_cleanup_exit_retry_authority_renewed",
                    "run": str(row["run_id"]),
                    "at": now,
                    "details": details,
                },
                24,
            )
            connection.execute(
                """
                INSERT OR IGNORE INTO audit_events(
                    event_id,event_type,run_id,occurred_at_utc,details_json
                ) VALUES(?,?,?,?,?)
                """,
                (
                    event_id,
                    "emergency_cleanup_exit_retry_authority_renewed",
                    str(row["run_id"]),
                    _to_db_time(now),
                    canonical_json(details),
                ),
            )
        return deadline

    def transition_intent(
        self,
        intent_id: str,
        *,
        expected_states: Iterable[OrderState],
        new_state: OrderState,
        source: str,
        occurred_at_utc: datetime | None = None,
        payload: Mapping[str, Any] | None = None,
        broker_order_id: str | None = None,
        last_error_code: str | None = None,
        increment_submission_attempts: bool = False,
        outbox_status: str | None = None,
    ) -> bool:
        if OrderState(new_state) is OrderState.SUBMITTING:
            raise StorageError(
                "SUBMITTING is reserved for the executor write-ahead transition"
            )
        return self._transition_intent(
            intent_id,
            expected_states=expected_states,
            new_state=new_state,
            source=source,
            occurred_at_utc=occurred_at_utc,
            payload=payload,
            broker_order_id=broker_order_id,
            last_error_code=last_error_code,
            increment_submission_attempts=increment_submission_attempts,
            outbox_status=outbox_status,
        )

    def _terminalize_zero_submit_validation_intent(
        self,
        intent_id: str,
        *,
        occurred_at_utc: datetime | None = None,
    ) -> bool:
        """Atomically abandon one validation intent proven never submitted.

        This private recovery primitive is deliberately narrower than the
        normal state machine.  It cannot operate after a submission attempt,
        after a broker identity was stored, or while the outbox is claimed.
        """

        require_identifier(intent_id, "intent_id")
        now = require_utc(occurred_at_utc or utc_now(), "occurred_at_utc")
        source = "zero_submit_validation_recovery"
        error_code = "broker_confirmed_never_submitted"
        payload = {
            "broker_order_confirmed_absent": True,
            "submission_attempts": 0,
            "broker_mutations": 0,
        }
        with self._transaction() as connection:
            row = connection.execute(
                """
                SELECT i.state, i.submission_attempts, i.broker_order_id,
                       i.last_error_code, o.status AS outbox_status
                FROM order_intents AS i
                JOIN outbox AS o ON o.intent_id = i.intent_id
                WHERE i.intent_id = ?
                """,
                (intent_id,),
            ).fetchone()
            if row is None:
                raise StorageError("zero-submit recovery intent is absent")
            if (
                OrderState(row["state"]) is OrderState.REJECTED
                and int(row["submission_attempts"]) == 0
                and row["broker_order_id"] is None
                and row["last_error_code"] == error_code
                and row["outbox_status"] == "blocked"
            ):
                return False
            if (
                OrderState(row["state"]) is not OrderState.PERSISTED
                or int(row["submission_attempts"]) != 0
                or row["broker_order_id"] is not None
                or row["outbox_status"] != "ready"
            ):
                raise StorageError(
                    "zero-submit recovery requires one untouched persisted outbox intent"
                )
            connection.execute(
                """
                UPDATE order_intents
                SET state = ?, last_error_code = ?, updated_at_utc = ?
                WHERE intent_id = ?
                """,
                (
                    OrderState.REJECTED.value,
                    error_code,
                    _to_db_time(now),
                    intent_id,
                ),
            )
            connection.execute(
                """
                UPDATE outbox
                SET status = 'blocked', claimed_by = NULL,
                    claim_expires_at_utc = NULL
                WHERE intent_id = ?
                """,
                (intent_id,),
            )
            event_id = "oe_" + stable_digest(
                {
                    "intent": intent_id,
                    "from": OrderState.PERSISTED.value,
                    "to": OrderState.REJECTED.value,
                    "source": source,
                    "at": now,
                    "payload": payload,
                },
                24,
            )
            connection.execute(
                """
                INSERT INTO order_events(
                    event_id, intent_id, from_state, to_state, source,
                    occurred_at_utc, payload_json
                ) VALUES(?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    event_id,
                    intent_id,
                    OrderState.PERSISTED.value,
                    OrderState.REJECTED.value,
                    source,
                    _to_db_time(now),
                    canonical_json(payload),
                ),
            )
        return True

    def _transition_to_submitting(
        self,
        intent_id: str,
        *,
        expected_state: OrderState,
        source: str,
        occurred_at_utc: datetime | None = None,
    ) -> bool:
        """Executor-only durable write-ahead transition."""

        expected_state = OrderState(expected_state)
        if expected_state not in {OrderState.PERSISTED, OrderState.SUBMIT_UNKNOWN}:
            raise StorageError("submission can begin only from a retryable state")
        return self._transition_intent(
            intent_id,
            expected_states={expected_state},
            new_state=OrderState.SUBMITTING,
            source=source,
            occurred_at_utc=occurred_at_utc,
            increment_submission_attempts=True,
            outbox_status="claimed",
        )

    def _transition_intent(
        self,
        intent_id: str,
        *,
        expected_states: Iterable[OrderState],
        new_state: OrderState,
        source: str,
        occurred_at_utc: datetime | None = None,
        payload: Mapping[str, Any] | None = None,
        broker_order_id: str | None = None,
        last_error_code: str | None = None,
        increment_submission_attempts: bool = False,
        outbox_status: str | None = None,
    ) -> bool:
        new_state = OrderState(new_state)
        expected = frozenset(OrderState(item) for item in expected_states)
        require_identifier(source, "transition source")
        if broker_order_id is not None:
            require_identifier(broker_order_id, "broker_order_id")
        if last_error_code is not None:
            require_identifier(last_error_code, "last_error_code")
        if outbox_status not in {None, "ready", "claimed", "done", "blocked"}:
            raise ValueError("invalid outbox status")
        now = require_utc(occurred_at_utc or utc_now(), "occurred_at_utc")
        clean_payload = redact_details(payload or {})
        with self._transaction() as connection:
            row = connection.execute(
                "SELECT state FROM order_intents WHERE intent_id = ?", (intent_id,)
            ).fetchone()
            if row is None:
                raise StorageError("unknown intent")
            current = OrderState(row["state"])
            if current is new_state:
                return False
            if current not in expected:
                raise StoredTransitionConflict(intent_id, current, new_state)
            connection.execute(
                """
                UPDATE order_intents SET
                    state = ?,
                    submission_attempts = submission_attempts + ?,
                    broker_order_id = COALESCE(?, broker_order_id),
                    last_error_code = ?,
                    updated_at_utc = ?
                WHERE intent_id = ?
                """,
                (
                    new_state.value,
                    int(increment_submission_attempts),
                    broker_order_id,
                    last_error_code,
                    _to_db_time(now),
                    intent_id,
                ),
            )
            if outbox_status is not None:
                connection.execute(
                    """
                    UPDATE outbox SET status = ?, claimed_by = NULL,
                        claim_expires_at_utc = NULL WHERE intent_id = ?
                    """,
                    (outbox_status, intent_id),
                )
            event_id = "oe_" + stable_digest(
                {
                    "intent": intent_id,
                    "from": current.value,
                    "to": new_state.value,
                    "source": source,
                    "at": now,
                    "payload": clean_payload,
                },
                24,
            )
            connection.execute(
                """
                INSERT INTO order_events(
                    event_id, intent_id, from_state, to_state, source,
                    occurred_at_utc, payload_json
                ) VALUES(?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    event_id,
                    intent_id,
                    current.value,
                    new_state.value,
                    source,
                    _to_db_time(now),
                    canonical_json(clean_payload),
                ),
            )
        return True

    def order_events(self, intent_id: str) -> tuple[Mapping[str, Any], ...]:
        rows = self._fetchall(
            # rowid preserves the transaction commit sequence even when an
            # injected deterministic clock gives several transitions the same
            # timestamp during replay/tests.
            "SELECT * FROM order_events WHERE intent_id = ? ORDER BY rowid",
            (intent_id,),
        )
        return tuple(
            {
                "event_id": row["event_id"],
                "intent_id": row["intent_id"],
                "from_state": row["from_state"],
                "to_state": row["to_state"],
                "source": row["source"],
                "occurred_at_utc": _from_db_time(row["occurred_at_utc"]),
                "payload": json.loads(row["payload_json"]),
            }
            for row in rows
        )

    def _stored_intent_from_row(self, row: sqlite3.Row) -> StoredIntent:
        payload = json.loads(row["payload_json"])
        candidate_payload = json.loads(row["candidate_json"])
        risk_payload = json.loads(row["risk_json"])
        intent = OrderIntent(
            intent_id=payload["intent_id"],
            candidate_id=payload["candidate_id"],
            run_id=payload["run_id"],
            correlation_id=payload["correlation_id"],
            strategy_id=payload["strategy_id"],
            strategy_version=payload["strategy_version"],
            model_id=payload["model_id"],
            symbol=payload["symbol"],
            side=OrderSide(payload["side"]),
            purpose=OrderPurpose(payload["purpose"]),
            client_order_id=payload["client_order_id"],
            created_at_utc=_from_db_time(payload["created_at_utc"].replace("Z", "+00:00")),
            risk_decision_id=payload["risk_decision_id"],
            risk_policy_hash=payload["risk_policy_hash"],
            source_event_ids=tuple(payload.get("source_event_ids") or ()),
            quantity=payload.get("quantity"),
            notional=payload.get("notional"),
            order_type=OrderType(payload["order_type"]),
            limit_price=payload.get("limit_price"),
            time_in_force=TimeInForce(payload["time_in_force"]),
            schema_version=payload.get("schema_version", "1"),
        )
        return StoredIntent(
            intent=intent,
            candidate=TradeCandidate(
                stable_id=candidate_payload["stable_id"],
                strategy_id=candidate_payload["strategy_id"],
                strategy_version=candidate_payload["strategy_version"],
                symbol=candidate_payload["symbol"],
                side=OrderSide(candidate_payload["side"]),
                observed_at_utc=_from_db_time(
                    candidate_payload["observed_at_utc"].replace("Z", "+00:00")
                ),
                available_at_utc=_from_db_time(
                    candidate_payload["available_at_utc"].replace("Z", "+00:00")
                ),
                run_id=candidate_payload["run_id"],
                correlation_id=candidate_payload["correlation_id"],
                source_event_ids=tuple(candidate_payload.get("source_event_ids") or ()),
                feature_snapshot_id=candidate_payload.get("feature_snapshot_id"),
                reason_codes=tuple(candidate_payload.get("reason_codes") or ()),
                exit_at_utc=(
                    None
                    if candidate_payload.get("exit_at_utc") is None
                    else _from_db_time(
                        candidate_payload["exit_at_utc"].replace("Z", "+00:00")
                    )
                ),
                label_horizon=(
                    None
                    if candidate_payload.get("label_horizon_seconds") is None
                    else timedelta(
                        seconds=float(candidate_payload["label_horizon_seconds"])
                    )
                ),
                stop_price=candidate_payload.get("stop_price"),
                take_profit=candidate_payload.get("take_profit"),
                base_notional=candidate_payload.get("base_notional"),
                base_quantity=candidate_payload.get("base_quantity"),
                model_id=candidate_payload["model_id"],
                purpose=OrderPurpose(candidate_payload["purpose"]),
                source=candidate_payload["source"],
                schema_version=candidate_payload.get("schema_version", "1"),
            ),
            risk_decision=RiskDecision(
                decision_id=risk_payload["decision_id"],
                candidate_id=risk_payload["candidate_id"],
                approved=bool(risk_payload["approved"]),
                reason_codes=tuple(risk_payload["reason_codes"]),
                profile=RiskProfileName(risk_payload["profile"]),
                policy_hash=risk_payload["policy_hash"],
                decided_at_utc=_from_db_time(
                    risk_payload["decided_at_utc"].replace("Z", "+00:00")
                ),
                approved_notional=risk_payload.get("approved_notional"),
                approved_quantity=risk_payload.get("approved_quantity"),
            ),
            state=OrderState(row["state"]),
            submission_attempts=int(row["submission_attempts"]),
            broker_order_id=row["broker_order_id"],
            last_error_code=row["last_error_code"],
            created_at_utc=_from_db_time(row["created_at_utc"]),
            updated_at_utc=_from_db_time(row["updated_at_utc"]),
            approval_expires_at_utc=_from_db_time(row["approval_expires_at_utc"]),
            approval_snapshot=json.loads(row["approval_snapshot_json"]),
        )

    # ---- owned fill ledger --------------------------------------------------

    def record_owned_fill(
        self,
        *,
        fill_id: str,
        client_order_id: str,
        run_id: str,
        symbol: str,
        side: OrderSide,
        quantity: Decimal,
        price: Decimal,
        occurred_at_utc: datetime,
    ) -> bool:
        require_identifier(fill_id, "fill_id")
        require_identifier(run_id, "run_id")
        symbol = require_symbol(symbol)
        quantity = finite_decimal(quantity, "quantity", positive=True)
        price = finite_decimal(price, "price", positive=True)
        occurred = require_utc(occurred_at_utc, "occurred_at_utc")
        with self._transaction() as connection:
            known = connection.execute(
                "SELECT * FROM order_intents WHERE client_order_id = ?", (client_order_id,)
            ).fetchone()
            if known is None or known["run_id"] != run_id:
                raise StorageError("fill is not attributable to a persisted owned intent")
            cursor = connection.execute(
                """
                INSERT OR IGNORE INTO owned_fills(
                    fill_id, client_order_id, run_id, symbol, side, quantity,
                    price, occurred_at_utc, busted
                ) VALUES(?, ?, ?, ?, ?, ?, ?, ?, 0)
                """,
                (
                    fill_id,
                    client_order_id,
                    run_id,
                    symbol,
                    OrderSide(side).value,
                    format(quantity, "f"),
                    format(price, "f"),
                    _to_db_time(occurred),
                ),
            )
            return cursor.rowcount == 1

    def bust_owned_fill(self, fill_id: str) -> bool:
        with self._transaction() as connection:
            cursor = connection.execute(
                "UPDATE owned_fills SET busted = 1 WHERE fill_id = ? AND busted = 0",
                (fill_id,),
            )
            return cursor.rowcount == 1

    def bust_owned_fills_for_client(self, client_order_id: str) -> int:
        with self._transaction() as connection:
            cursor = connection.execute(
                """
                UPDATE owned_fills SET busted = 1
                WHERE client_order_id = ? AND busted = 0
                """,
                (client_order_id,),
            )
            return cursor.rowcount

    def recorded_fill_quantity(self, client_order_id: str) -> Decimal:
        rows = self._fetchall(
            """
            SELECT quantity FROM owned_fills
            WHERE client_order_id = ? AND busted = 0
            """,
            (client_order_id,),
        )
        return sum(
            (
                finite_decimal(row["quantity"], "stored fill quantity", positive=True)
                for row in rows
            ),
            Decimal("0"),
        )

    def owned_quantity(self, run_id: str, symbol: str) -> Decimal:
        symbol = require_symbol(symbol)
        rows = self._fetchall(
            """
            SELECT side, quantity FROM owned_fills
            WHERE run_id = ? AND symbol = ? AND busted = 0
            """,
            (run_id, symbol),
        )
        total = Decimal("0")
        for row in rows:
            quantity = finite_decimal(row["quantity"], "stored fill quantity", positive=True)
            total += quantity if row["side"] == OrderSide.BUY.value else -quantity
        return total

    def owned_positions(self, run_id: str) -> Mapping[str, Decimal]:
        rows = self._fetchall(
            """
            SELECT symbol, side, quantity FROM owned_fills
            WHERE run_id = ? AND busted = 0 ORDER BY symbol
            """,
            (run_id,),
        )
        positions: dict[str, Decimal] = {}
        for row in rows:
            quantity = finite_decimal(row["quantity"], "stored fill quantity", positive=True)
            direction = quantity if row["side"] == OrderSide.BUY.value else -quantity
            positions[row["symbol"]] = positions.get(row["symbol"], Decimal("0")) + direction
        return {symbol: quantity for symbol, quantity in positions.items() if quantity != 0}

    def ledger_risk_metrics(
        self,
        *,
        run_id: str,
        symbol: str,
        now_utc: datetime,
        observed_future_tolerance: timedelta = timedelta(0),
    ) -> Mapping[str, Any]:
        """Derive account-wide counters/exposure from the owned fill ledger.

        Remaining cost exposure and realized daily loss use deterministic FIFO
        lots.  An over-sell is treated as ledger corruption and fails closed.

        Provider event clocks can be slightly ahead of the local host even
        though the event has already been received and durably reconciled.  A
        caller performing online risk checks may therefore supply a small,
        explicit tolerance.  The default remains zero so replay and historical
        as-of queries keep strict chronological semantics.
        """

        require_identifier(run_id, "run_id")
        symbol = require_symbol(symbol)
        now = require_utc(now_utc, "now_utc")
        if (
            not isinstance(observed_future_tolerance, timedelta)
            or observed_future_tolerance < timedelta(0)
            or observed_future_tolerance > timedelta(minutes=1)
        ):
            raise ValueError(
                "observed_future_tolerance must be between zero and one minute"
            )
        observed_cutoff = now + observed_future_tolerance
        day_start = now.replace(hour=0, minute=0, second=0, microsecond=0)
        rows = self._fetchall(
            """
            SELECT rowid, run_id, symbol, side, quantity, price, occurred_at_utc
            FROM owned_fills
            WHERE busted = 0 AND occurred_at_utc <= ?
            ORDER BY occurred_at_utc, rowid
            """,
            (_to_db_time(observed_cutoff),),
        )
        quantities: dict[tuple[str, str], Decimal] = {}
        lots: dict[tuple[str, str], list[list[Decimal]]] = {}
        round_trips_today = 0
        realized_pnl_today = Decimal("0")
        for row in rows:
            key = (row["run_id"], row["symbol"])
            side = OrderSide(row["side"])
            quantity = finite_decimal(row["quantity"], "stored fill quantity", positive=True)
            price = finite_decimal(row["price"], "stored fill price", positive=True)
            occurred = _from_db_time(row["occurred_at_utc"])
            before = quantities.get(key, Decimal("0"))
            if side is OrderSide.BUY:
                quantities[key] = before + quantity
                lots.setdefault(key, []).append([quantity, price])
                continue
            if quantity > before:
                raise StorageError("owned fill ledger contains an unowned sell")
            remaining = quantity
            key_lots = lots.setdefault(key, [])
            while remaining > 0:
                if not key_lots:
                    raise StorageError("owned fill ledger has no lot for a sell")
                lot_quantity, lot_price = key_lots[0]
                consumed = min(remaining, lot_quantity)
                if occurred >= day_start:
                    realized_pnl_today += (price - lot_price) * consumed
                remaining -= consumed
                lot_quantity -= consumed
                if lot_quantity == 0:
                    key_lots.pop(0)
                else:
                    key_lots[0][0] = lot_quantity
            after = before - quantity
            quantities[key] = after
            if occurred >= day_start and before > 0 and after == 0:
                round_trips_today += 1

        positions_by_symbol: dict[str, Decimal] = {}
        for (_owner_run, owned_symbol), quantity in quantities.items():
            if quantity != 0:
                positions_by_symbol[owned_symbol] = (
                    positions_by_symbol.get(owned_symbol, Decimal("0")) + quantity
                )
        remaining_cost = sum(
            (
                lot_quantity * lot_price
                for key_lots in lots.values()
                for lot_quantity, lot_price in key_lots
            ),
            Decimal("0"),
        )
        owned_cost = sum(
            (
                lot_quantity * lot_price
                for lot_quantity, lot_price in lots.get((run_id, symbol), [])
            ),
            Decimal("0"),
        )
        return {
            "current_positions": sum(
                1 for quantity in positions_by_symbol.values() if quantity != 0
            ),
            "current_gross_notional": remaining_cost,
            "owned_cost_notional": owned_cost,
            "round_trips_today": round_trips_today,
            "realized_session_pnl": realized_pnl_today,
            "daily_loss": max(Decimal("0"), -realized_pnl_today),
            "owned_quantity": quantities.get((run_id, symbol), Decimal("0")),
        }

    # ---- audit trail --------------------------------------------------------

    def append_audit(
        self,
        event_type: str,
        run_id: str | None,
        details: Mapping[str, Any],
        *,
        occurred_at_utc: datetime | None = None,
    ) -> AuditEvent:
        require_identifier(event_type, "event_type")
        if run_id is not None:
            require_identifier(run_id, "run_id")
        occurred = require_utc(occurred_at_utc or utc_now(), "occurred_at_utc")
        clean = redact_details(details)
        event_id = "ae_" + stable_digest(
            {
                "type": event_type,
                "run": run_id,
                "at": occurred,
                "details": clean,
            },
            24,
        )
        event = AuditEvent(event_id, event_type, run_id, occurred, clean)
        with self._transaction() as connection:
            connection.execute(
                """
                INSERT OR IGNORE INTO audit_events(
                    event_id, event_type, run_id, occurred_at_utc, details_json
                ) VALUES(?, ?, ?, ?, ?)
                """,
                (
                    event.event_id,
                    event.event_type,
                    event.run_id,
                    _to_db_time(event.occurred_at_utc),
                    canonical_json(clean),
                ),
            )
        return event

    def audit_events(self, event_type: str | None = None) -> tuple[AuditEvent, ...]:
        if event_type is None:
            rows = self._fetchall(
                "SELECT * FROM audit_events ORDER BY occurred_at_utc, event_id"
            )
        else:
            rows = self._fetchall(
                """
                SELECT * FROM audit_events WHERE event_type = ?
                ORDER BY occurred_at_utc, event_id
                """,
                (event_type,),
            )
        return tuple(
            AuditEvent(
                event_id=row["event_id"],
                event_type=row["event_type"],
                run_id=row["run_id"],
                occurred_at_utc=_from_db_time(row["occurred_at_utc"]),
                details=json.loads(row["details_json"]),
            )
            for row in rows
        )


class SQLiteLease:
    """Owner-scoped lease for the sole order writer."""

    def __init__(
        self,
        store: CoreStore,
        *,
        owner_id: str,
        name: str = "order_writer",
        ttl: timedelta = timedelta(seconds=15),
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self.store = store
        self.owner_id = require_identifier(owner_id, "owner_id")
        self.name = require_identifier(name, "lease name")
        if ttl <= timedelta(0):
            raise ValueError("lease ttl must be positive")
        self.ttl = ttl
        self.clock = clock
        self._acquired = False
        self._acquisition_token: str | None = None
        self._ever_acquired = False

    def _authority_acquisition_token(self) -> str:
        """Return the private generation binding to trusted authority code."""

        if not self._acquired or self._acquisition_token is None:
            raise LeaseLost("the order-writer lease acquisition is unavailable")
        return self._acquisition_token

    @property
    def acquired(self) -> bool:
        return (
            self._acquired
            and self._acquisition_token is not None
            and self.store.lease_is_held(
                self.name,
                self.owner_id,
                self._acquisition_token,
                now_utc=self.clock(),
                clock=self.clock,
            )
        )

    def acquire(self) -> bool:
        if self.acquired:
            return True
        if self._ever_acquired:
            self._acquired = False
            self._acquisition_token = None
            return False
        self._acquired = False
        self._acquisition_token = None
        observed_at = require_utc(self.clock(), "lease acquisition observed time")
        acquired_token = self.store.acquire_lease(
            self.name,
            self.owner_id,
            now_utc=observed_at,
            clock=self.clock,
            ttl=self.ttl,
        )
        if acquired_token is None:
            return False
        self._acquisition_token = acquired_token
        self._acquired = True
        self._ever_acquired = True
        return True

    def require_held(self) -> None:
        if not self.acquired:
            self._acquired = False
            self._acquisition_token = None
            raise LeaseLost("the order-writer lease is not held")

    def heartbeat(self) -> bool:
        if not self._acquired:
            return False
        if self._acquisition_token is None:
            self._acquired = False
            return False
        observed_at = require_utc(self.clock(), "lease heartbeat observed time")
        ok = self.store.heartbeat_lease(
            self.name,
            self.owner_id,
            self._acquisition_token,
            now_utc=observed_at,
            clock=self.clock,
            ttl=self.ttl,
        )
        if not ok:
            self._acquired = False
            self._acquisition_token = None
        return ok

    def release(self) -> bool:
        if not self._acquired:
            return False
        if self._acquisition_token is None:
            self._acquired = False
            return False
        released = self.store.release_lease(
            self.name,
            self.owner_id,
            self._acquisition_token,
        )
        self._acquired = False
        self._acquisition_token = None
        return released

    def __enter__(self) -> "SQLiteLease":
        if not self.acquire():
            raise LeaseUnavailable("another process holds the order-writer lease")
        return self

    def __exit__(self, *_: object) -> None:
        self.release()


class LeaseWatchdog:
    """Background heartbeat that freezes execution if the writer lease is lost."""

    def __init__(
        self,
        lease: SQLiteLease,
        *,
        interval: timedelta | None = None,
        on_lost: Callable[[], None] | None = None,
    ) -> None:
        self.lease = lease
        self.interval = interval or max(timedelta(milliseconds=100), lease.ttl / 3)
        if self.interval <= timedelta(0) or self.interval >= lease.ttl:
            raise ValueError("watchdog interval must be positive and shorter than the lease ttl")
        self.on_lost = on_lost or self._default_on_lost
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self.lost = False

    def _default_on_lost(self) -> None:
        self.lease.store.freeze("writer_lease_lost")

    def start(self) -> None:
        self.lease.require_held()
        if self._thread is not None and self._thread.is_alive():
            raise RuntimeError("watchdog is already running")
        self._stop.clear()
        self._thread = threading.Thread(
            target=self._run,
            name="aab4-order-writer-watchdog",
            daemon=True,
        )
        self._thread.start()

    def _run(self) -> None:
        while not self._stop.wait(self.interval.total_seconds()):
            try:
                if not self.lease.heartbeat():
                    self.lost = True
                    self.on_lost()
                    return
            except Exception:
                self.lost = True
                try:
                    self.on_lost()
                finally:
                    return

    def stop(self, timeout: float = 2.0) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=timeout)

    def __enter__(self) -> "LeaseWatchdog":
        self.start()
        return self

    def __exit__(self, *_: object) -> None:
        self.stop()
