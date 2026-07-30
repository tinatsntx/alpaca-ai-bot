"""Read-only, reconciled production risk facts for autonomous PAPER sessions.

This module is the causal bridge between typed Alpaca PAPER account truth, the
owned local ledger, immutable percentage sizing authorities, and the pure V8
risk engine.  It has no broker mutation methods.  Session anchors are immutable
and content addressed; lifetime high-water equity, the capital ceiling, active
risk stage, and drawdown recovery state live in a separate append-only,
content-addressed governance chain.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
import hashlib
import json
import os
from pathlib import Path
import secrets
import tempfile
from typing import Callable, Mapping, Protocol, runtime_checkable

from .config import PAPER_TRADING_HOST
from .domain import (
    AccountSnapshot,
    BrokerOrder,
    OrderPurpose,
    OrderState,
    PositionSnapshot,
    TERMINAL_ORDER_STATES,
    canonical_json,
    finite_decimal,
    require_symbol,
    require_utc,
    utc_now,
)
from .market_calendar import MarketSession
from .percent_equity_risk import (
    CanaryStageEvidence,
    PercentEquityRiskPolicy,
    RiskBudgetSnapshot,
    RiskStage,
    V8_UNIVERSE,
    can_promote_canary_to_standard,
    paper_canary_policy,
    paper_standard_policy,
)
from .storage import CoreStore, StoredIntent
from .swing_ownership import (
    SWING_RUN_PREFIX,
    SwingOwnershipError,
    swing_marked_exposure_by_symbol,
)


STARTUP_ANCHOR_SCHEMA = "production_risk_startup_anchor_v1"
STARTUP_POINTER_SCHEMA = "production_risk_startup_pointer_v1"
GOVERNANCE_STATE_SCHEMA = "production_risk_governance_state_v1"
GOVERNANCE_POINTER_SCHEMA = "production_risk_governance_pointer_v1"
_LEDGER_PROBE_RUN_ID = "production_risk_probe"
_DRAWDOWN_ENTRY_LOCK = Decimal("0.03")
_DRAWDOWN_SAFE_DISABLED = Decimal("0.05")
_CLEAN_RECOVERY_SESSIONS = 5
_PRISTINE_LOCAL_ONLY_STATES = frozenset({OrderState.PERSISTED})
_AUTHORITY_BINDING_FIELDS = (
    "authority_sha256",
    "source_candidate_sha256",
    "sized_candidate_sha256",
    "candidate_proof_sha256",
    "policy_sha256",
    "snapshot_sha256",
    "request_sha256",
    "decision_sha256",
)


class ProductionRiskError(RuntimeError):
    """Current account, ledger, or immutable risk truth is not trustworthy."""


@runtime_checkable
class PaperRiskReadClient(Protocol):
    """The only broker capabilities available to the risk snapshot source."""

    @property
    def trading_host(self) -> str: ...

    def get_account(self) -> AccountSnapshot: ...

    def list_open_orders(self) -> tuple[BrokerOrder, ...]: ...

    def list_positions(self) -> tuple[PositionSnapshot, ...]: ...


@dataclass(frozen=True, slots=True)
class _ReconciledTruth:
    account: AccountSnapshot
    open_orders: tuple[BrokerOrder, ...]
    positions: tuple[PositionSnapshot, ...]
    intents: tuple[StoredIntent, ...]
    unresolved_intents: tuple[StoredIntent, ...]
    completed_at_utc: datetime


@dataclass(frozen=True, slots=True)
class _ExposureTruth:
    owned_gross_exposure: Decimal
    total_account_gross_exposure: Decimal
    symbol_gross_exposure: Decimal
    owned_open_risk: Decimal
    total_account_open_risk: Decimal
    symbol_open_risk: Decimal
    pending_entry_notional: Decimal
    pending_symbol_notional: Decimal
    pending_order_risk: Decimal
    pending_symbol_risk: Decimal
    realized_session_pnl: Decimal
    unrealized_session_pnl: Decimal
    execution_cost_reserve: Decimal
    current_positions: int
    completed_round_trips: int


def _parse_utc(value: object, name: str) -> datetime:
    if not isinstance(value, str):
        raise ProductionRiskError(f"{name} is not a timestamp")
    try:
        return require_utc(datetime.fromisoformat(value.replace("Z", "+00:00")), name)
    except (TypeError, ValueError):
        raise ProductionRiskError(f"{name} is not a valid UTC timestamp") from None


def _decimal(value: object, name: str, *, positive: bool = False) -> Decimal:
    if isinstance(value, bool) or not isinstance(value, (Decimal, int, str)):
        raise ProductionRiskError(f"{name} is not a finite decimal")
    try:
        return finite_decimal(
            value,
            name,
            positive=positive,
            nonnegative=not positive,
        )
    except (TypeError, ValueError):
        raise ProductionRiskError(f"{name} is not a finite decimal") from None


def _signed_decimal(value: object, name: str) -> Decimal:
    if isinstance(value, bool) or not isinstance(value, (Decimal, int, str)):
        raise ProductionRiskError(f"{name} is not a finite decimal")
    try:
        return finite_decimal(value, name)
    except (TypeError, ValueError):
        raise ProductionRiskError(f"{name} is not a finite decimal") from None


def _positive_integer(value: object, name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise ProductionRiskError(f"{name} is not a positive integer")
    return value


def _sha256(value: object) -> str:
    return hashlib.sha256(canonical_json(value).encode("utf-8")).hexdigest()


class ProductionPaperRiskSnapshotSource:
    """Capture durable V8 risk facts without any broker write authority.

    ``paper_risk_capital_ceiling`` is first-use bound to the enrolled account.
    Later instances may retain or decrease it; removing or increasing a finite
    ceiling fails closed.  It is unrelated to the isolated $25 broker-plumbing
    lifecycle.
    """

    def __init__(
        self,
        *,
        read_client: PaperRiskReadClient,
        store: CoreStore,
        state_root: Path,
        clock: Callable[[], datetime] = utc_now,
        paper_risk_capital_ceiling: Decimal | None = None,
    ) -> None:
        if not isinstance(store, CoreStore):
            raise TypeError("store must be a CoreStore")
        if not callable(clock):
            raise TypeError("clock must be callable")
        if getattr(read_client, "trading_host", None) != PAPER_TRADING_HOST:
            raise ProductionRiskError("risk reads require the exact Alpaca paper host")
        root = Path(state_root)
        if root.exists() and not root.is_dir():
            raise ProductionRiskError("risk state root must be a directory")
        self.read_client = read_client
        self.store = store
        self.state_root = root / "production_risk"
        self.anchor_root = self.state_root / "startup_anchors"
        self.pointer_root = self.anchor_root / "by_session"
        self.content_root = self.anchor_root / "content"
        self.governance_root = self.state_root / "governance"
        self.governance_content_root = self.governance_root / "content"
        self.governance_pointer_path = self.governance_root / "head.json"
        self.pointer_root.mkdir(parents=True, exist_ok=True)
        self.content_root.mkdir(parents=True, exist_ok=True)
        self.governance_content_root.mkdir(parents=True, exist_ok=True)
        self._clock_source = clock
        self.paper_risk_capital_ceiling = (
            None
            if paper_risk_capital_ceiling is None
            else finite_decimal(
                paper_risk_capital_ceiling,
                "paper_risk_capital_ceiling",
                positive=True,
            )
        )

    def _clock(self) -> datetime:
        return require_utc(self._clock_source(), "production risk clock")

    @staticmethod
    def _canonical_policy(policy: PercentEquityRiskPolicy) -> PercentEquityRiskPolicy:
        if not isinstance(policy, PercentEquityRiskPolicy):
            raise ProductionRiskError("an exact V8 PAPER risk policy is required")
        for expected in (paper_canary_policy(), paper_standard_policy()):
            if secrets.compare_digest(policy.policy_sha256, expected.policy_sha256):
                return expected
        raise ProductionRiskError(
            "policy differs from exact PAPER_CANARY/PAPER_STANDARD V8"
        )

    @staticmethod
    def _policy_for_hash(policy_sha256: object) -> PercentEquityRiskPolicy:
        if not isinstance(policy_sha256, str):
            raise ProductionRiskError("risk policy hash is unavailable")
        for policy in (paper_canary_policy(), paper_standard_policy()):
            if secrets.compare_digest(policy_sha256, policy.policy_sha256):
                return policy
        raise ProductionRiskError("risk policy hash is not an exact V8 paper policy")

    @staticmethod
    def _session_payload(session: MarketSession) -> dict[str, object]:
        return {
            "session_date": session.session_date.isoformat(),
            "open_utc": session.open_utc,
            "close_utc": session.close_utc,
            "calendar_name": session.calendar_name,
            "calendar_version": session.calendar_version,
            "source": session.source,
            "is_early_close": session.is_early_close,
            "session_checksum": session.checksum,
        }

    @staticmethod
    def _require_official_session(session: MarketSession) -> None:
        if (
            not isinstance(session, MarketSession)
            or session.calendar_name != "XNYS"
            or not session.source.startswith("alpaca")
        ):
            raise ProductionRiskError("an official Alpaca XNYS session is required")

    def _pointer_path(self, session_date: date) -> Path:
        return self.pointer_root / f"{session_date.isoformat()}.json"

    def _content_path(self, digest: str) -> Path:
        return self.content_root / digest[:2] / f"{digest}.json"

    def _governance_content_path(self, digest: str) -> Path:
        return self.governance_content_root / digest[:2] / f"{digest}.json"

    @staticmethod
    def _write_exclusive(path: Path, body: bytes) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        try:
            with path.open("xb") as handle:
                handle.write(body)
                handle.flush()
                os.fsync(handle.fileno())
            try:
                os.chmod(path, 0o600)
            except OSError:
                pass
        except FileExistsError:
            try:
                existing = path.read_bytes()
            except OSError as exc:
                raise ProductionRiskError(
                    "immutable risk evidence is unreadable"
                ) from exc
            if existing != body:
                raise ProductionRiskError("immutable risk evidence already differs")

    @staticmethod
    def _write_pointer_atomic(path: Path, body: bytes) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        temporary_name: str | None = None
        try:
            with tempfile.NamedTemporaryFile(
                mode="wb",
                prefix=f".{path.name}.",
                suffix=".tmp",
                dir=path.parent,
                delete=False,
            ) as handle:
                temporary_name = handle.name
                handle.write(body)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temporary_name, path)
            temporary_name = None
            try:
                os.chmod(path, 0o600)
            except OSError:
                pass
        except OSError as exc:
            raise ProductionRiskError("risk governance pointer update failed") from exc
        finally:
            if temporary_name is not None:
                try:
                    Path(temporary_name).unlink(missing_ok=True)
                except OSError:
                    pass

    @staticmethod
    def _canonical_document(body: bytes, *, description: str) -> Mapping[str, object]:
        try:
            document = json.loads(body)
        except json.JSONDecodeError as exc:
            raise ProductionRiskError(f"{description} is unreadable") from exc
        if not isinstance(document, dict):
            raise ProductionRiskError(f"{description} is invalid")
        if body != canonical_json(document).encode("utf-8") + b"\n":
            raise ProductionRiskError(f"{description} is noncanonical")
        return document

    def _load_governance(self) -> tuple[Mapping[str, object], str]:
        try:
            pointer_bytes = self.governance_pointer_path.read_bytes()
        except FileNotFoundError:
            if any(self.governance_content_root.glob("*/*.json")):
                raise ProductionRiskError("risk governance head is missing") from None
            raise
        except OSError as exc:
            raise ProductionRiskError("risk governance head is unreadable") from exc
        pointer = self._canonical_document(
            pointer_bytes,
            description="risk governance head",
        )
        head_digest = pointer.get("state_sha256")
        if (
            pointer.get("schema_version") != GOVERNANCE_POINTER_SCHEMA
            or not isinstance(head_digest, str)
            or len(head_digest) != 64
        ):
            raise ProductionRiskError("risk governance head is invalid")

        documents: dict[str, Mapping[str, object]] = {}
        revisions: dict[int, str] = {}
        for path in sorted(self.governance_content_root.glob("*/*.json")):
            try:
                body = path.read_bytes()
            except OSError as exc:
                raise ProductionRiskError(
                    "risk governance content is unreadable"
                ) from exc
            digest = hashlib.sha256(body).hexdigest()
            if path.stem != digest:
                raise ProductionRiskError("risk governance content hash is invalid")
            document = self._canonical_document(
                body,
                description="risk governance content",
            )
            revision = document.get("revision")
            if (
                document.get("schema_version") != GOVERNANCE_STATE_SCHEMA
                or isinstance(revision, bool)
                or not isinstance(revision, int)
                or revision < 1
            ):
                raise ProductionRiskError("risk governance content envelope is invalid")
            if revision in revisions:
                raise ProductionRiskError("risk governance revision is ambiguous")
            revisions[revision] = digest
            documents[digest] = document
        if head_digest not in documents or not revisions:
            raise ProductionRiskError("risk governance head content is unavailable")
        head = documents[head_digest]
        head_revision = head.get("revision")
        if head_revision != max(revisions):
            raise ProductionRiskError("risk governance head was rolled back")

        visited: set[str] = set()
        cursor: str | None = head_digest
        expected_revision = _positive_integer(head_revision, "governance revision")
        while cursor is not None:
            if cursor in visited or cursor not in documents:
                raise ProductionRiskError("risk governance hash chain is invalid")
            document = documents[cursor]
            if document.get("revision") != expected_revision:
                raise ProductionRiskError("risk governance revision chain is invalid")
            visited.add(cursor)
            previous = document.get("previous_state_sha256")
            if previous is not None and (
                not isinstance(previous, str) or len(previous) != 64
            ):
                raise ProductionRiskError("risk governance predecessor is invalid")
            cursor = previous
            expected_revision -= 1
        if expected_revision != 0 or visited != set(documents):
            raise ProductionRiskError("risk governance history is incomplete or forked")
        self._validate_governance_state(head)
        return head, head_digest

    def _validate_governance_state(self, state: Mapping[str, object]) -> None:
        binding = self.store.get_account_binding()
        if (
            binding is None
            or state.get("account_identity_fingerprint") != binding.account_hash
        ):
            raise ProductionRiskError("risk governance account identity changed")
        high_water = _decimal(
            state.get("high_water_equity"), "high_water_equity", positive=True
        )
        ceiling_raw = state.get("paper_risk_capital_ceiling")
        if ceiling_raw is not None:
            _decimal(ceiling_raw, "paper_risk_capital_ceiling", positive=True)
        policy = self._policy_for_hash(state.get("risk_policy_sha256"))
        if state.get("active_risk_stage") != policy.stage.value:
            raise ProductionRiskError("risk governance stage and policy differ")
        for name in ("drawdown_lock_active", "safe_disabled_research_only"):
            if not isinstance(state.get(name), bool):
                raise ProductionRiskError(f"risk governance {name} is invalid")
        sessions = state.get("clean_recovery_sessions")
        if not isinstance(sessions, list) or len(set(sessions)) != len(sessions):
            raise ProductionRiskError("drawdown recovery session evidence is invalid")
        try:
            parsed_sessions = [date.fromisoformat(str(value)) for value in sessions]
        except ValueError:
            raise ProductionRiskError(
                "drawdown recovery session date is invalid"
            ) from None
        if parsed_sessions != sorted(parsed_sessions):
            raise ProductionRiskError(
                "drawdown recovery sessions are not chronological"
            )
        if (
            state.get("drawdown_lock_active")
            and policy.stage is not RiskStage.PAPER_CANARY
        ):
            raise ProductionRiskError("drawdown recovery must remain PAPER_CANARY")
        if state.get("safe_disabled_research_only") and not state.get(
            "drawdown_lock_active"
        ):
            raise ProductionRiskError("safe-disabled governance lost its entry lock")
        generation = state.get("promotion_evidence_generation", 0)
        if (
            isinstance(generation, bool)
            or not isinstance(generation, int)
            or generation < 0
        ):
            raise ProductionRiskError("promotion evidence generation is invalid")
        eligible_after = state.get("promotion_evidence_eligible_after_utc")
        if generation == 0:
            if eligible_after is not None:
                raise ProductionRiskError(
                    "initial promotion evidence generation has an invalid cutoff"
                )
        elif eligible_after is None:
            raise ProductionRiskError("promotion evidence cutoff is unavailable")
        else:
            _parse_utc(eligible_after, "promotion evidence cutoff")
        _parse_utc(state.get("updated_at_utc"), "governance updated_at_utc")
        del high_water

    def _persist_governance_state(
        self,
        state: Mapping[str, object],
    ) -> tuple[Mapping[str, object], str]:
        body = canonical_json(state).encode("utf-8") + b"\n"
        digest = hashlib.sha256(body).hexdigest()
        self._write_exclusive(self._governance_content_path(digest), body)
        pointer = {
            "schema_version": GOVERNANCE_POINTER_SCHEMA,
            "state_sha256": digest,
            "revision": state["revision"],
        }
        self._write_pointer_atomic(
            self.governance_pointer_path,
            canonical_json(pointer).encode("utf-8") + b"\n",
        )
        loaded, loaded_digest = self._load_governance()
        if loaded_digest != digest:
            raise ProductionRiskError("persisted risk governance state differs")
        return loaded, loaded_digest

    def _initial_governance_state(
        self,
        truth: _ReconciledTruth,
        *,
        session_date: date,
    ) -> tuple[Mapping[str, object], str]:
        binding = self.store.get_account_binding()
        if binding is None:
            raise ProductionRiskError("paper account binding is unavailable")
        high_water = max(truth.account.last_equity, truth.account.equity)
        current_drawdown = (high_water - truth.account.equity) / high_water
        locked = current_drawdown >= _DRAWDOWN_ENTRY_LOCK
        safe_disabled = current_drawdown >= _DRAWDOWN_SAFE_DISABLED
        policy = paper_canary_policy()
        state = {
            "schema_version": GOVERNANCE_STATE_SCHEMA,
            "revision": 1,
            "previous_state_sha256": None,
            "account_identity_fingerprint": binding.account_hash,
            "high_water_equity": high_water,
            "paper_risk_capital_ceiling": self.paper_risk_capital_ceiling,
            "active_risk_stage": policy.stage.value,
            "risk_policy_sha256": policy.policy_sha256,
            "drawdown_lock_active": locked,
            "drawdown_lock_triggered_session": (
                session_date.isoformat() if locked else None
            ),
            "clean_recovery_sessions": [],
            "last_completed_clean_session": None,
            "safe_disabled_research_only": safe_disabled,
            "promotion_evidence_sha256": None,
            "promotion_evidence_generation": 0,
            "promotion_evidence_eligible_after_utc": None,
            "updated_at_utc": truth.completed_at_utc,
            "update_reason": (
                "INITIAL_FIVE_PERCENT_SAFE_DISABLED"
                if safe_disabled
                else "INITIAL_THREE_PERCENT_ENTRY_LOCK"
                if locked
                else "INITIAL_ACCOUNT_BINDING"
            ),
        }
        return self._persist_governance_state(state)

    def _transition_governance(
        self,
        current: Mapping[str, object],
        current_digest: str,
        *,
        changes: Mapping[str, object],
        reason: str,
    ) -> tuple[Mapping[str, object], str]:
        updated = dict(current)
        updated.update(changes)
        updated.update(
            {
                "schema_version": GOVERNANCE_STATE_SCHEMA,
                "revision": _positive_integer(
                    current.get("revision"),
                    "governance revision",
                )
                + 1,
                "previous_state_sha256": current_digest,
                "updated_at_utc": self._clock(),
                "update_reason": reason,
            }
        )
        if canonical_json(updated) == canonical_json(current):
            return current, current_digest
        return self._persist_governance_state(updated)

    def _apply_account_governance(
        self,
        truth: _ReconciledTruth,
        *,
        session_date: date,
        requested_policy: PercentEquityRiskPolicy | None,
    ) -> tuple[Mapping[str, object], str]:
        try:
            state, digest = self._load_governance()
        except FileNotFoundError:
            state, digest = self._initial_governance_state(
                truth,
                session_date=session_date,
            )
        binding = self.store.get_account_binding()
        if (
            binding is None
            or state.get("account_identity_fingerprint") != binding.account_hash
        ):
            raise ProductionRiskError("risk governance account identity changed")

        bound_ceiling_raw = state.get("paper_risk_capital_ceiling")
        bound_ceiling = (
            None
            if bound_ceiling_raw is None
            else _decimal(
                bound_ceiling_raw, "bound paper risk capital ceiling", positive=True
            )
        )
        requested_ceiling = self.paper_risk_capital_ceiling
        if bound_ceiling is not None and (
            requested_ceiling is None or requested_ceiling > bound_ceiling
        ):
            raise ProductionRiskError(
                "paper risk capital ceiling cannot be removed or increased"
            )

        prior_high = _decimal(
            state.get("high_water_equity"), "high_water_equity", positive=True
        )
        high_water = max(prior_high, truth.account.last_equity, truth.account.equity)
        drawdown = (high_water - truth.account.equity) / high_water
        changes: dict[str, object] = {}
        reasons: list[str] = []
        if high_water != prior_high:
            changes["high_water_equity"] = high_water
            reasons.append("LIFETIME_HIGH_WATER_ADVANCED")
        if requested_ceiling != bound_ceiling:
            changes["paper_risk_capital_ceiling"] = requested_ceiling
            reasons.append("CAPITAL_CEILING_DECREASED")

        locked = bool(state.get("drawdown_lock_active"))
        safe_disabled = bool(state.get("safe_disabled_research_only"))
        if drawdown >= _DRAWDOWN_SAFE_DISABLED and not safe_disabled:
            changes.update(
                {
                    "safe_disabled_research_only": True,
                    "drawdown_lock_active": True,
                    "drawdown_lock_triggered_session": session_date.isoformat(),
                    "clean_recovery_sessions": [],
                    "active_risk_stage": RiskStage.PAPER_CANARY.value,
                    "risk_policy_sha256": paper_canary_policy().policy_sha256,
                }
            )
            reasons.append("FIVE_PERCENT_SAFE_DISABLED")
        elif drawdown >= _DRAWDOWN_ENTRY_LOCK and not locked:
            changes.update(
                {
                    "drawdown_lock_active": True,
                    "drawdown_lock_triggered_session": session_date.isoformat(),
                    "clean_recovery_sessions": [],
                    "active_risk_stage": RiskStage.PAPER_CANARY.value,
                    "risk_policy_sha256": paper_canary_policy().policy_sha256,
                }
            )
            reasons.append("THREE_PERCENT_ENTRY_LOCK")
        elif locked or safe_disabled:
            if state.get("active_risk_stage") != RiskStage.PAPER_CANARY.value:
                changes.update(
                    {
                        "active_risk_stage": RiskStage.PAPER_CANARY.value,
                        "risk_policy_sha256": paper_canary_policy().policy_sha256,
                    }
                )
                reasons.append("DRAWDOWN_RECOVERY_DEMOTION")

        if changes:
            state, digest = self._transition_governance(
                state,
                digest,
                changes=changes,
                reason="+".join(reasons),
            )
        if requested_policy is not None:
            canonical_policy = self._canonical_policy(requested_policy)
            if not secrets.compare_digest(
                canonical_policy.policy_sha256,
                str(state.get("risk_policy_sha256")),
            ):
                # A fresh account observation may atomically demote Standard
                # to Canary by activating the immutable drawdown lock.  Return
                # that safer policy to the session caller instead of turning
                # the successful de-risking transition into an opaque startup
                # failure.  Every other requested-policy mismatch remains a
                # fail-closed error.
                drawdown_demoted_standard = bool(
                    state.get("drawdown_lock_active")
                    and canonical_policy.stage is RiskStage.PAPER_STANDARD
                    and state.get("active_risk_stage")
                    == RiskStage.PAPER_CANARY.value
                    and state.get("risk_policy_sha256")
                    == paper_canary_policy().policy_sha256
                )
                if not drawdown_demoted_standard:
                    raise ProductionRiskError(
                        "requested policy is not the active durable risk stage"
                    )
        return state, digest

    @staticmethod
    def _governance_status(
        state: Mapping[str, object],
        digest: str,
    ) -> Mapping[str, object]:
        raw_sessions = state.get("clean_recovery_sessions")
        if not isinstance(raw_sessions, list):
            raise ProductionRiskError("drawdown recovery session evidence is invalid")
        clean_sessions = tuple(str(value) for value in raw_sessions)
        locked = bool(state["drawdown_lock_active"])
        safe_disabled = bool(state["safe_disabled_research_only"])
        return {
            "schema_version": GOVERNANCE_STATE_SCHEMA,
            "state_sha256": digest,
            "revision": state["revision"],
            "high_water_equity": _decimal(
                state["high_water_equity"],
                "high_water_equity",
                positive=True,
            ),
            "paper_risk_capital_ceiling": (
                None
                if state.get("paper_risk_capital_ceiling") is None
                else _decimal(
                    state["paper_risk_capital_ceiling"],
                    "paper_risk_capital_ceiling",
                    positive=True,
                )
            ),
            "active_risk_stage": state["active_risk_stage"],
            "risk_policy_sha256": state["risk_policy_sha256"],
            "drawdown_lock_active": locked,
            "clean_recovery_sessions": clean_sessions,
            "clean_recovery_sessions_required": _CLEAN_RECOVERY_SESSIONS,
            "clean_recovery_sessions_remaining": (
                None
                if safe_disabled
                else max(0, _CLEAN_RECOVERY_SESSIONS - len(clean_sessions))
                if locked
                else 0
            ),
            "new_entry_authority": (
                "SAFE_DISABLED_RESEARCH_ONLY"
                if safe_disabled
                else "BLOCKED_DRAWDOWN_RECOVERY"
                if locked
                else "ELIGIBLE_FOR_ACTIVE_POLICY_EVALUATION"
            ),
            "safe_disabled_research_only": safe_disabled,
            "safe_disabled_signal": (
                "SAFE_DISABLED_RESEARCH_ONLY" if safe_disabled else "NONE"
            ),
            "promotion_evidence_generation": state.get(
                "promotion_evidence_generation", 0
            ),
            "promotion_evidence_eligible_after_utc": (
                None
                if state.get("promotion_evidence_eligible_after_utc") is None
                else _parse_utc(
                    state["promotion_evidence_eligible_after_utc"],
                    "promotion evidence cutoff",
                )
            ),
            "live_money_authority": "STRUCTURALLY_FORBIDDEN",
        }

    def governance_status(self) -> Mapping[str, object]:
        """Return the verified lifetime risk-governance head without broker I/O."""

        state, digest = self._load_governance()
        return self._governance_status(state, digest)

    def capture_flat_drawdown_recovery_observation(self) -> Mapping[str, object]:
        """Prove GET-only flatness before the controller enters recovery.

        This deliberately exposes no mutation capability.  It binds a fresh
        broker/ledger reconciliation to the content-addressed drawdown state
        and the sole-writer lease so a session with no candidate can still
        reach SAFE_DISABLED without inventing cleanup evidence.
        """

        state, digest = self._load_governance()
        truth = self._read_and_reconcile()
        lease = self.store.get_lease("order_writer")
        lease_active = bool(
            lease is not None and lease.expires_at_utc > truth.completed_at_utc
        )
        return {
            "schema_version": "flat_drawdown_recovery_observation_v1",
            "state_sha256": digest,
            "account_identity_fingerprint": state[
                "account_identity_fingerprint"
            ],
            "observed_at_utc": truth.completed_at_utc,
            "drawdown_lock_active": bool(state["drawdown_lock_active"]),
            "safe_disabled_research_only": bool(
                state["safe_disabled_research_only"]
            ),
            "broker_positions": len(truth.positions),
            "open_orders": len(truth.open_orders),
            "unresolved_intents": len(truth.unresolved_intents),
            "executor_lease_active": lease_active,
            "reconciled_flat": bool(
                not truth.positions
                and not truth.open_orders
                and not truth.unresolved_intents
                and not lease_active
            ),
            "paper_host": PAPER_TRADING_HOST,
            "broker_write_authority": "NONE",
        }

    def active_policy(
        self,
        evidence: CanaryStageEvidence | None = None,
    ) -> PercentEquityRiskPolicy:
        """Return the durable stage, optionally applying the typed V8 promotion gate.

        Before the first account snapshot, only PAPER_CANARY can be returned and
        promotion is refused because no account-bound governance chain exists.
        During any drawdown lock or safe-disabled state, the result is always
        PAPER_CANARY.  Incomplete evidence never promotes.
        """

        try:
            state, digest = self._load_governance()
        except FileNotFoundError:
            if evidence is not None:
                raise ProductionRiskError(
                    "capture account-bound risk governance before stage promotion"
                ) from None
            return paper_canary_policy()
        if bool(state["drawdown_lock_active"]) or bool(
            state["safe_disabled_research_only"]
        ):
            return paper_canary_policy()
        current = self._policy_for_hash(state["risk_policy_sha256"])
        if current.stage is RiskStage.PAPER_STANDARD:
            return current
        if evidence is None:
            return current
        if not isinstance(evidence, CanaryStageEvidence):
            raise ProductionRiskError(
                "stage evidence must be typed CanaryStageEvidence"
            )
        if not can_promote_canary_to_standard(evidence):
            return current
        generation = state.get("promotion_evidence_generation", 0)
        eligible_after_raw = state.get("promotion_evidence_eligible_after_utc")
        eligible_after = (
            None
            if eligible_after_raw is None
            else _parse_utc(eligible_after_raw, "promotion evidence cutoff")
        )
        if generation:
            if (
                evidence.promotion_evidence_generation != generation
                or evidence.promotion_evidence_eligible_after_utc != eligible_after
                or evidence.promotion_governance_state_sha256 != digest
            ):
                return current
        promoted = paper_standard_policy()
        state, _ = self._transition_governance(
            state,
            digest,
            changes={
                "active_risk_stage": promoted.stage.value,
                "risk_policy_sha256": promoted.policy_sha256,
                "promotion_evidence_sha256": _sha256(evidence),
            },
            reason="TYPED_CANARY_EVIDENCE_PROMOTION",
        )
        return self._policy_for_hash(state["risk_policy_sha256"])

    def _aggregate_local_positions(
        self,
        intents: tuple[StoredIntent, ...],
    ) -> dict[str, Decimal]:
        positions: dict[str, Decimal] = {}
        for run_id in sorted({item.intent.run_id for item in intents}):
            for symbol, quantity in self.store.owned_positions(run_id).items():
                if symbol not in V8_UNIVERSE or quantity < 0:
                    raise ProductionRiskError(
                        "local position is outside the long-only V8 envelope"
                    )
                positions[symbol] = positions.get(symbol, Decimal("0")) + quantity
        return {
            symbol: quantity for symbol, quantity in positions.items() if quantity != 0
        }

    @staticmethod
    def _order_matches(stored: StoredIntent, broker: BrokerOrder) -> bool:
        intent = stored.intent
        return bool(
            intent.client_order_id == broker.client_order_id
            and intent.symbol == broker.symbol
            and intent.side is broker.side
            and intent.quantity == broker.quantity
            and intent.notional == broker.notional
            and stored.state not in TERMINAL_ORDER_STATES
            and broker.state not in TERMINAL_ORDER_STATES
            and (broker.run_id is None or broker.run_id == intent.run_id)
            and (
                stored.broker_order_id is None
                or stored.broker_order_id == broker.broker_order_id
            )
        )

    def _read_and_reconcile(self) -> _ReconciledTruth:
        if getattr(self.read_client, "trading_host", None) != PAPER_TRADING_HOST:
            raise ProductionRiskError("paper read endpoint changed")
        if not self.store.integrity_check():
            raise ProductionRiskError("core ledger integrity check failed")
        binding = self.store.get_account_binding()
        if binding is None or not binding.dedicated:
            raise ProductionRiskError("a dedicated enrolled paper account is required")
        try:
            account = self.read_client.get_account()
            open_orders = tuple(self.read_client.list_open_orders())
            positions = tuple(self.read_client.list_positions())
        except Exception as exc:
            raise ProductionRiskError("current paper risk reads failed") from exc
        completed = self._clock()
        if not isinstance(account, AccountSnapshot):
            raise ProductionRiskError("paper account response is not typed")
        if account.account_id != binding.account_id:
            raise ProductionRiskError("paper account differs from enrolled binding")
        if account.account_blocked is None:
            raise ProductionRiskError("account blocked status is unavailable")
        if account.observed_at_utc > completed:
            raise ProductionRiskError("account observation is future-dated")
        if any(not isinstance(item, BrokerOrder) for item in open_orders):
            raise ProductionRiskError("open order response is not typed")
        if any(not isinstance(item, PositionSnapshot) for item in positions):
            raise ProductionRiskError("position response is not typed")
        if any(item.updated_at_utc > completed for item in open_orders) or any(
            item.observed_at_utc > completed for item in positions
        ):
            raise ProductionRiskError("broker state observation is future-dated")

        all_intents = self.store.list_intents()
        unresolved = tuple(
            item for item in all_intents if item.state not in TERMINAL_ORDER_STATES
        )
        local_by_client = {item.intent.client_order_id: item for item in unresolved}
        if len(local_by_client) != len(unresolved):
            raise ProductionRiskError(
                "local unresolved client order identity is ambiguous"
            )
        broker_by_client: dict[str, BrokerOrder] = {}
        for order in open_orders:
            if order.client_order_id in broker_by_client:
                raise ProductionRiskError("broker returned a duplicate open order")
            broker_by_client[order.client_order_id] = order
        if not set(broker_by_client).issubset(local_by_client):
            raise ProductionRiskError("broker returned an unowned open order")
        for client_id, order in broker_by_client.items():
            if not order.owned or not self._order_matches(
                local_by_client[client_id], order
            ):
                raise ProductionRiskError(
                    "open order is unowned or differs from its intent"
                )
        for client_id, stored in local_by_client.items():
            if client_id in broker_by_client:
                continue
            if (
                stored.state not in _PRISTINE_LOCAL_ONLY_STATES
                or stored.submission_attempts != 0
                or stored.broker_order_id is not None
            ):
                raise ProductionRiskError(
                    "unresolved local order lacks broker-confirmed state"
                )

        broker_positions: dict[str, Decimal] = {}
        for position in positions:
            if position.symbol not in V8_UNIVERSE or position.quantity < 0:
                raise ProductionRiskError(
                    "broker position is outside the long-only V8 envelope"
                )
            if position.symbol in broker_positions:
                raise ProductionRiskError("broker returned a duplicate position")
            if position.quantity:
                broker_positions[position.symbol] = position.quantity
        local_positions = self._aggregate_local_positions(all_intents)
        if broker_positions != local_positions:
            raise ProductionRiskError(
                "broker positions differ from the owned fill ledger"
            )
        return _ReconciledTruth(
            account,
            open_orders,
            positions,
            all_intents,
            unresolved,
            completed,
        )

    def _validated_authority(self, stored: StoredIntent) -> Mapping[str, object]:
        binding = stored.approval_snapshot.get("percentage_execution_authority")
        if not isinstance(binding, Mapping):
            raise ProductionRiskError("active entry lacks percentage risk authority")
        authority_id = binding.get("authority_id")
        authority = (
            self.store.percentage_execution_authority(authority_id)
            if isinstance(authority_id, str)
            else None
        )
        if authority is None:
            raise ProductionRiskError("percentage risk authority is unavailable")
        material = {
            key: value
            for key, value in authority.items()
            if key
            not in {"authority_sha256", "consumed_by_intent_id", "consumed_at_utc"}
        }
        expected_hash = hashlib.sha256(
            canonical_json(material).encode("utf-8")
        ).hexdigest()
        candidate_hash = hashlib.sha256(
            canonical_json(stored.candidate.to_dict()).encode("utf-8")
        ).hexdigest()
        try:
            approved_quantity = _decimal(
                authority.get("approved_quantity"),
                "authority approved_quantity",
                positive=True,
            )
            approved_notional = _decimal(
                authority.get("approved_notional"),
                "authority approved_notional",
                positive=True,
            )
            approved_stop_risk = _decimal(
                authority.get("approved_stop_risk"),
                "authority approved_stop_risk",
                positive=True,
            )
            worst_case_entry_price = _decimal(
                authority.get("worst_case_entry_price"),
                "authority worst_case_entry_price",
                positive=True,
            )
            risk_per_share = _decimal(
                authority.get("risk_per_share"),
                "authority risk_per_share",
                positive=True,
            )
            policy = self._policy_for_hash(authority.get("policy_sha256"))
            valid = bool(
                secrets.compare_digest(
                    str(authority.get("authority_sha256", "")),
                    expected_hash,
                )
                and authority.get("authority_id") == authority_id
                and authority.get("run_id") == stored.intent.run_id
                and authority.get("source_candidate_id") == stored.candidate.stable_id
                and authority.get("consumed_by_intent_id") == stored.intent.intent_id
                and all(
                    binding.get(name) == authority.get(name)
                    for name in _AUTHORITY_BINDING_FIELDS
                )
                and authority.get("sized_candidate_sha256") == candidate_hash
                and authority.get("policy_sha256") == stored.intent.risk_policy_hash
                and approved_quantity == stored.intent.quantity
                and stored.risk_decision.approved_quantity == stored.intent.quantity
                and stored.intent.purpose is OrderPurpose.ENTRY
                and approved_notional == approved_quantity * worst_case_entry_price
                and approved_stop_risk == approved_quantity * risk_per_share
                and _decimal(
                    authority.get("risk_per_trade_pct"),
                    "authority risk_per_trade_pct",
                    positive=True,
                )
                == policy.risk_per_trade_pct
                and _decimal(
                    authority.get("max_position_notional_pct"),
                    "authority max_position_notional_pct",
                    positive=True,
                )
                == policy.max_position_notional_pct
                and _decimal(
                    authority.get("buying_power_reserve_factor"),
                    "authority buying_power_reserve_factor",
                    positive=True,
                )
                == policy.buying_power_reserve_factor
                and _decimal(
                    authority.get("leverage_cap"),
                    "authority leverage_cap",
                    positive=True,
                )
                == policy.leverage_cap
            )
        except (ArithmeticError, TypeError, ValueError):
            valid = False
        if not valid:
            raise ProductionRiskError(
                "percentage risk authority is missing or tampered"
            )
        return authority

    def _ledger_metrics(
        self,
        *,
        run_id: str,
        symbol: str,
        observed_at_utc: datetime,
    ) -> Mapping[str, object]:
        try:
            return self.store.ledger_risk_metrics(
                run_id=run_id,
                symbol=require_symbol(symbol),
                now_utc=observed_at_utc,
            )
        except Exception as exc:
            raise ProductionRiskError(
                "owned fill ledger risk metrics are unavailable"
            ) from exc

    def _exposure_truth(
        self,
        truth: _ReconciledTruth,
        *,
        symbol: str,
        observed_at_utc: datetime,
    ) -> _ExposureTruth:
        broker_by_client = {order.client_order_id: order for order in truth.open_orders}
        run_ids = sorted({stored.intent.run_id for stored in truth.intents})
        all_local_by_run_symbol: dict[tuple[str, str], Decimal] = {}
        for run_id in run_ids:
            for owned_symbol in V8_UNIVERSE:
                quantity = self.store.owned_quantity(run_id, owned_symbol)
                if quantity < 0:
                    raise ProductionRiskError(
                        "owned fill ledger contains a short position"
                    )
                if quantity:
                    all_local_by_run_symbol[(run_id, owned_symbol)] = quantity
        local_by_run_symbol = {
            key: quantity
            for key, quantity in all_local_by_run_symbol.items()
            if not key[0].startswith(SWING_RUN_PREFIX)
        }

        gross_by_symbol = {item: Decimal("0") for item in V8_UNIVERSE}
        unrealized_session_pnl = Decimal("0")
        try:
            swing_marked = swing_marked_exposure_by_symbol(
                store=self.store,
                broker_positions=truth.positions,
            )
        except SwingOwnershipError as exc:
            raise ProductionRiskError(
                "swing ownership cannot be excluded from day exposure"
            ) from exc
        for position in truth.positions:
            if (
                position.market_value is None
                or position.unrealized_intraday_pnl is None
            ):
                raise ProductionRiskError(
                    "current position market value or intraday P&L is unavailable"
                )
            day_market_value = position.market_value - swing_marked.get(
                position.symbol, Decimal("0")
            )
            if day_market_value < 0:
                raise ProductionRiskError(
                    "swing marked exposure exceeds broker market value"
                )
            gross_by_symbol[position.symbol] += day_market_value
            unrealized_session_pnl += position.unrealized_intraday_pnl
        open_risk_by_symbol = {item: Decimal("0") for item in V8_UNIVERSE}
        execution_cost_reserve = Decimal("0")
        authority_risk_used: dict[str, Decimal] = {}
        authority_risk_limit: dict[str, Decimal] = {}

        def record_authority_risk(
            authority: Mapping[str, object],
            risk_amount: Decimal,
        ) -> None:
            authority_id = authority.get("authority_id")
            if not isinstance(authority_id, str) or not authority_id:
                raise ProductionRiskError(
                    "percentage risk authority identity is invalid"
                )
            approved_stop_risk = _decimal(
                authority.get("approved_stop_risk"),
                "authority approved_stop_risk",
                positive=True,
            )
            prior_limit = authority_risk_limit.setdefault(
                authority_id, approved_stop_risk
            )
            if prior_limit != approved_stop_risk:
                raise ProductionRiskError(
                    "percentage risk authority limit is inconsistent"
                )
            used = authority_risk_used.get(authority_id, Decimal("0")) + risk_amount
            if used > approved_stop_risk:
                raise ProductionRiskError(
                    "filled plus remaining risk exceeds approved stop-risk authority"
                )
            authority_risk_used[authority_id] = used

        for (run_id, owned_symbol), _quantity in local_by_run_symbol.items():
            entries = tuple(
                stored
                for stored in truth.intents
                if stored.intent.run_id == run_id
                and stored.intent.symbol == owned_symbol
                and stored.intent.purpose is OrderPurpose.ENTRY
                and self.store.recorded_fill_quantity(stored.intent.client_order_id) > 0
            )
            if len(entries) != 1:
                raise ProductionRiskError(
                    "owned position does not have one attributable entry intent"
                )
            stored = entries[0]
            authority = self._validated_authority(stored)
            metrics = self._ledger_metrics(
                run_id=run_id,
                symbol=owned_symbol,
                observed_at_utc=observed_at_utc,
            )
            cost_notional = _decimal(
                metrics.get("owned_cost_notional"),
                "owned_cost_notional",
            )
            if cost_notional <= 0 or stored.candidate.stop_price is None:
                raise ProductionRiskError(
                    "owned position cost basis or protective stop is unavailable"
                )
            worst_case_entry_price = _decimal(
                authority["worst_case_entry_price"],
                "authority worst_case_entry_price",
                positive=True,
            )
            risk_per_share = _decimal(
                authority["risk_per_share"],
                "authority risk_per_share",
                positive=True,
            )
            planned_stop_distance = worst_case_entry_price - stored.candidate.stop_price
            execution_buffer_per_share = risk_per_share - planned_stop_distance
            if planned_stop_distance <= 0 or execution_buffer_per_share < 0:
                raise ProductionRiskError(
                    "percentage authority stop distance or execution buffer is invalid"
                )
            actual_entry_price = cost_notional / _quantity
            actual_stop_distance = (
                max(worst_case_entry_price, actual_entry_price)
                - stored.candidate.stop_price
            )
            adverse_entry_delta = max(
                Decimal("0"), actual_entry_price - worst_case_entry_price
            )
            remaining_execution_buffer = max(
                Decimal("0"),
                execution_buffer_per_share - adverse_entry_delta,
            )
            actual_stop_risk = _quantity * actual_stop_distance
            filled_execution_reserve = _quantity * remaining_execution_buffer
            record_authority_risk(
                authority,
                actual_stop_risk + filled_execution_reserve,
            )
            open_risk_by_symbol[owned_symbol] += actual_stop_risk
            execution_cost_reserve += filled_execution_reserve

        pending_by_symbol = {item: Decimal("0") for item in V8_UNIVERSE}
        pending_risk_by_symbol = {item: Decimal("0") for item in V8_UNIVERSE}
        pending_symbols: set[str] = set()
        for stored in truth.unresolved_intents:
            if stored.intent.purpose is not OrderPurpose.ENTRY:
                continue
            if stored.intent.run_id.startswith(SWING_RUN_PREFIX):
                continue
            authority = self._validated_authority(stored)
            approved_quantity = _decimal(
                authority["approved_quantity"],
                "authority approved_quantity",
                positive=True,
            )
            broker = broker_by_client.get(stored.intent.client_order_id)
            local_filled = self.store.recorded_fill_quantity(
                stored.intent.client_order_id
            )
            broker_filled = Decimal("0") if broker is None else broker.filled_quantity
            if local_filled != broker_filled or broker_filled > approved_quantity:
                raise ProductionRiskError(
                    "pending entry local and broker fill quantities differ"
                )
            remaining = approved_quantity - broker_filled
            if remaining <= 0:
                raise ProductionRiskError(
                    "nonterminal entry has no remaining broker-confirmed quantity"
                )
            pending_symbols.add(stored.intent.symbol)
            worst_case_entry_price = _decimal(
                authority["worst_case_entry_price"],
                "authority worst_case_entry_price",
                positive=True,
            )
            if stored.candidate.stop_price is None:
                raise ProductionRiskError(
                    "pending entry protective stop is unavailable"
                )
            stop_distance = worst_case_entry_price - stored.candidate.stop_price
            risk_per_share = _decimal(
                authority["risk_per_share"],
                "authority risk_per_share",
                positive=True,
            )
            execution_buffer_per_share = risk_per_share - stop_distance
            if stop_distance <= 0 or execution_buffer_per_share < 0:
                raise ProductionRiskError(
                    "pending entry stop distance or execution buffer is invalid"
                )
            pending_by_symbol[stored.intent.symbol] += (
                remaining * worst_case_entry_price
            )
            remaining_stop_risk = remaining * stop_distance
            remaining_execution_reserve = remaining * execution_buffer_per_share
            record_authority_risk(
                authority,
                remaining_stop_risk + remaining_execution_reserve,
            )
            pending_risk_by_symbol[stored.intent.symbol] += remaining_stop_risk
            execution_cost_reserve += remaining_execution_reserve

        probe = self._ledger_metrics(
            run_id=_LEDGER_PROBE_RUN_ID,
            symbol=symbol,
            observed_at_utc=observed_at_utc,
        )
        broker_position_symbols = {
            item.symbol for item in truth.positions if item.quantity != 0
        }
        local_position_symbols = {
            owned_symbol
            for (_run_id, owned_symbol), quantity in all_local_by_run_symbol.items()
            if quantity != 0
        }
        if broker_position_symbols != local_position_symbols:
            raise ProductionRiskError(
                "position symbol reconstruction differs from broker"
            )
        reported_positions = probe.get("current_positions")
        if (
            isinstance(reported_positions, bool)
            or not isinstance(reported_positions, int)
            or reported_positions != len(local_position_symbols)
        ):
            raise ProductionRiskError("fill-ledger position count is inconsistent")
        round_trips = probe.get("round_trips_today")
        if isinstance(round_trips, bool) or not isinstance(round_trips, int):
            raise ProductionRiskError("round-trip ledger count is invalid")
        realized_session_pnl = _signed_decimal(
            probe.get("realized_session_pnl"),
            "realized_session_pnl",
        )
        owned_gross = sum(gross_by_symbol.values(), Decimal("0"))
        owned_open_risk = sum(open_risk_by_symbol.values(), Decimal("0"))
        pending_notional = sum(pending_by_symbol.values(), Decimal("0"))
        pending_risk = sum(pending_risk_by_symbol.values(), Decimal("0"))
        return _ExposureTruth(
            owned_gross_exposure=owned_gross,
            total_account_gross_exposure=owned_gross,
            symbol_gross_exposure=gross_by_symbol[symbol],
            owned_open_risk=owned_open_risk,
            total_account_open_risk=owned_open_risk,
            symbol_open_risk=open_risk_by_symbol[symbol],
            pending_entry_notional=pending_notional,
            pending_symbol_notional=pending_by_symbol[symbol],
            pending_order_risk=pending_risk,
            pending_symbol_risk=pending_risk_by_symbol[symbol],
            realized_session_pnl=realized_session_pnl,
            unrealized_session_pnl=unrealized_session_pnl,
            execution_cost_reserve=execution_cost_reserve,
            current_positions=len(
                {
                    owned_symbol
                    for (run_id, owned_symbol), quantity in local_by_run_symbol.items()
                    if quantity != 0
                }
                | pending_symbols
            ),
            completed_round_trips=round_trips,
        )

    def _risk_snapshot(
        self,
        *,
        truth: _ReconciledTruth,
        governance: Mapping[str, object],
        session_date: date,
        observed_at_utc: datetime,
        start_of_day_equity: Decimal,
        symbol: str,
        policy: PercentEquityRiskPolicy,
    ) -> RiskBudgetSnapshot:
        exposure = self._exposure_truth(
            truth,
            symbol=symbol,
            observed_at_utc=observed_at_utc,
        )
        binding = self.store.get_account_binding()
        if binding is None:
            raise ProductionRiskError("paper account binding is unavailable")
        return RiskBudgetSnapshot(
            account_identity_fingerprint=binding.account_hash,
            session_date=session_date,
            observed_at_utc=observed_at_utc,
            start_of_day_equity=start_of_day_equity,
            current_equity=truth.account.equity,
            buying_power=truth.account.buying_power,
            cash=truth.account.cash,
            owned_gross_exposure=exposure.owned_gross_exposure,
            total_account_gross_exposure=exposure.total_account_gross_exposure,
            symbol_gross_exposure=exposure.symbol_gross_exposure,
            cluster_gross_exposure=exposure.total_account_gross_exposure,
            owned_open_risk=exposure.owned_open_risk,
            total_account_open_risk=exposure.total_account_open_risk,
            symbol_open_risk=exposure.symbol_open_risk,
            cluster_open_risk=exposure.total_account_open_risk,
            pending_entry_notional=exposure.pending_entry_notional,
            pending_symbol_notional=exposure.pending_symbol_notional,
            pending_cluster_notional=exposure.pending_entry_notional,
            pending_order_risk=exposure.pending_order_risk,
            pending_symbol_risk=exposure.pending_symbol_risk,
            pending_cluster_risk=exposure.pending_order_risk,
            realized_session_pnl=exposure.realized_session_pnl,
            unrealized_session_pnl=exposure.unrealized_session_pnl,
            execution_cost_reserve=exposure.execution_cost_reserve,
            high_water_equity=_decimal(
                governance["high_water_equity"],
                "high_water_equity",
                positive=True,
            ),
            policy=policy,
            paper_risk_capital_ceiling=self.paper_risk_capital_ceiling,
            current_positions=exposure.current_positions,
            completed_round_trips=exposure.completed_round_trips,
            account_reconciled=True,
            broker_state_consistent=True,
            trading_blocked=truth.account.trading_blocked,
            account_blocked=bool(truth.account.account_blocked),
        )

    def _anchor_document(
        self,
        session: MarketSession,
        snapshot: RiskBudgetSnapshot,
    ) -> dict[str, object]:
        return {
            "schema_version": STARTUP_ANCHOR_SCHEMA,
            "paper_host": PAPER_TRADING_HOST,
            "session": self._session_payload(session),
            "risk_policy_sha256": snapshot.policy.policy_sha256,
            "snapshot_sha256": snapshot.snapshot_sha256,
            "snapshot": snapshot.to_dict(),
            "broker_write_authority": "NONE",
        }

    def _persist_anchor(
        self,
        session: MarketSession,
        snapshot: RiskBudgetSnapshot,
    ) -> RiskBudgetSnapshot:
        document = self._anchor_document(session, snapshot)
        body = canonical_json(document).encode("utf-8") + b"\n"
        digest = hashlib.sha256(body).hexdigest()
        self._write_exclusive(self._content_path(digest), body)
        pointer = {
            "schema_version": STARTUP_POINTER_SCHEMA,
            "session_date": session.session_date.isoformat(),
            "session_checksum": session.checksum,
            "anchor_sha256": digest,
        }
        pointer_body = canonical_json(pointer).encode("utf-8") + b"\n"
        self._write_exclusive(self._pointer_path(session.session_date), pointer_body)
        loaded, _ = self._load_anchor(session.session_date, expected_session=session)
        if loaded.snapshot_sha256 != snapshot.snapshot_sha256:
            raise ProductionRiskError("persisted startup anchor differs from capture")
        return loaded

    def _snapshot_from_mapping(
        self,
        payload: object,
        *,
        policy: PercentEquityRiskPolicy,
    ) -> RiskBudgetSnapshot:
        if not isinstance(payload, dict):
            raise ProductionRiskError("startup snapshot payload is invalid")
        try:
            return RiskBudgetSnapshot(
                account_identity_fingerprint=str(
                    payload["account_identity_fingerprint"]
                ),
                session_date=date.fromisoformat(str(payload["session_date"])),
                observed_at_utc=_parse_utc(
                    payload["observed_at_utc"], "observed_at_utc"
                ),
                start_of_day_equity=_decimal(
                    payload["start_of_day_equity"], "start_of_day_equity", positive=True
                ),
                current_equity=_decimal(
                    payload["current_equity"], "current_equity", positive=True
                ),
                buying_power=_decimal(payload["buying_power"], "buying_power"),
                cash=(
                    None
                    if payload.get("cash") is None
                    else _decimal(payload["cash"], "cash")
                ),
                owned_gross_exposure=_decimal(
                    payload["owned_gross_exposure"], "owned_gross_exposure"
                ),
                total_account_gross_exposure=_decimal(
                    payload["total_account_gross_exposure"],
                    "total_account_gross_exposure",
                ),
                symbol_gross_exposure=_decimal(
                    payload["symbol_gross_exposure"], "symbol_gross_exposure"
                ),
                cluster_gross_exposure=_decimal(
                    payload["cluster_gross_exposure"], "cluster_gross_exposure"
                ),
                owned_open_risk=_decimal(payload["owned_open_risk"], "owned_open_risk"),
                total_account_open_risk=_decimal(
                    payload["total_account_open_risk"], "total_account_open_risk"
                ),
                symbol_open_risk=_decimal(
                    payload["symbol_open_risk"], "symbol_open_risk"
                ),
                cluster_open_risk=_decimal(
                    payload["cluster_open_risk"], "cluster_open_risk"
                ),
                pending_entry_notional=_decimal(
                    payload["pending_entry_notional"], "pending_entry_notional"
                ),
                pending_symbol_notional=_decimal(
                    payload["pending_symbol_notional"], "pending_symbol_notional"
                ),
                pending_cluster_notional=_decimal(
                    payload["pending_cluster_notional"], "pending_cluster_notional"
                ),
                pending_order_risk=_decimal(
                    payload["pending_order_risk"], "pending_order_risk"
                ),
                pending_symbol_risk=_decimal(
                    payload["pending_symbol_risk"], "pending_symbol_risk"
                ),
                pending_cluster_risk=_decimal(
                    payload["pending_cluster_risk"], "pending_cluster_risk"
                ),
                realized_session_pnl=_signed_decimal(
                    payload["realized_session_pnl"], "realized_session_pnl"
                ),
                unrealized_session_pnl=_signed_decimal(
                    payload["unrealized_session_pnl"], "unrealized_session_pnl"
                ),
                execution_cost_reserve=_decimal(
                    payload["execution_cost_reserve"], "execution_cost_reserve"
                ),
                high_water_equity=_decimal(
                    payload["high_water_equity"], "high_water_equity", positive=True
                ),
                policy=policy,
                paper_risk_capital_ceiling=(
                    None
                    if payload.get("paper_risk_capital_ceiling") is None
                    else _decimal(
                        payload["paper_risk_capital_ceiling"],
                        "paper_risk_capital_ceiling",
                        positive=True,
                    )
                ),
                current_positions=int(payload["current_positions"]),
                completed_round_trips=int(payload["completed_round_trips"]),
                account_reconciled=payload["account_reconciled"],
                broker_state_consistent=payload["broker_state_consistent"],
                trading_blocked=payload["trading_blocked"],
                account_blocked=payload["account_blocked"],
            )
        except (KeyError, TypeError, ValueError) as exc:
            raise ProductionRiskError(
                "startup snapshot cannot be reconstructed"
            ) from exc

    def _load_anchor(
        self,
        session_date: date,
        *,
        expected_session: MarketSession | None = None,
    ) -> tuple[RiskBudgetSnapshot, Mapping[str, object]]:
        pointer_path = self._pointer_path(session_date)
        try:
            pointer_bytes = pointer_path.read_bytes()
        except FileNotFoundError:
            raise
        except OSError as exc:
            raise ProductionRiskError("startup anchor pointer is unreadable") from exc
        pointer = self._canonical_document(
            pointer_bytes,
            description="startup anchor pointer",
        )
        if (
            pointer.get("schema_version") != STARTUP_POINTER_SCHEMA
            or pointer.get("session_date") != session_date.isoformat()
        ):
            raise ProductionRiskError("startup anchor pointer is invalid")
        digest = pointer.get("anchor_sha256")
        if not isinstance(digest, str) or len(digest) != 64:
            raise ProductionRiskError("startup anchor digest is invalid")
        try:
            body = self._content_path(digest).read_bytes()
        except OSError as exc:
            raise ProductionRiskError("startup anchor content is unavailable") from exc
        if hashlib.sha256(body).hexdigest() != digest:
            raise ProductionRiskError("startup anchor content hash is invalid")
        document = self._canonical_document(body, description="startup anchor content")
        if (
            document.get("schema_version") != STARTUP_ANCHOR_SCHEMA
            or document.get("paper_host") != PAPER_TRADING_HOST
            or document.get("broker_write_authority") != "NONE"
        ):
            raise ProductionRiskError("startup anchor envelope is invalid")
        policy = self._policy_for_hash(document.get("risk_policy_sha256"))
        snapshot = self._snapshot_from_mapping(document.get("snapshot"), policy=policy)
        if (
            snapshot.snapshot_sha256 != document.get("snapshot_sha256")
            or snapshot.session_date != session_date
            or snapshot.paper_risk_capital_ceiling != self.paper_risk_capital_ceiling
        ):
            raise ProductionRiskError(
                "startup anchor snapshot hash or policy input changed"
            )
        session_payload = document.get("session")
        if not isinstance(session_payload, dict):
            raise ProductionRiskError("startup anchor session is invalid")
        if pointer.get("session_checksum") != session_payload.get("session_checksum"):
            raise ProductionRiskError("startup anchor session checksum differs")
        if expected_session is not None and canonical_json(
            session_payload
        ) != canonical_json(self._session_payload(expected_session)):
            raise ProductionRiskError(
                "official session definition changed after anchoring"
            )
        return snapshot, session_payload

    def capture_and_persist_startup(
        self,
        session: MarketSession,
        policy: PercentEquityRiskPolicy,
    ) -> RiskBudgetSnapshot:
        canonical_policy = self._canonical_policy(policy)
        self._require_official_session(session)
        truth = self._read_and_reconcile()
        try:
            existing, _ = self._load_anchor(
                session.session_date,
                expected_session=session,
            )
        except FileNotFoundError:
            existing = None
        # An existing anchor freezes the policy for the entire official
        # session. Lifetime governance may demote the next session to Canary,
        # but a restarted process must still be able to reconcile and close a
        # position opened under the frozen policy. New decision snapshots will
        # observe the demotion and therefore fail closed into owner recovery.
        governance, _ = self._apply_account_governance(
            truth,
            session_date=session.session_date,
            requested_policy=(canonical_policy if existing is None else None),
        )
        binding = self.store.get_account_binding()
        if binding is None or binding.account_hash != (
            existing.account_identity_fingerprint
            if existing is not None
            else binding.account_hash
        ):
            raise ProductionRiskError("startup anchor account identity changed")
        if existing is not None:
            if existing.policy.policy_sha256 != canonical_policy.policy_sha256:
                raise ProductionRiskError(
                    "startup anchor has a different active policy"
                )
            return existing
        if self.store.is_frozen:
            raise ProductionRiskError("core order store is frozen")
        if not truth.account.order_entry_eligible:
            raise ProductionRiskError(
                "paper account is not eligible for risk evaluation"
            )
        if not session.contains(truth.completed_at_utc):
            raise ProductionRiskError("startup risk capture is outside official RTH")
        effective_policy = self._policy_for_hash(governance["risk_policy_sha256"])
        if (
            effective_policy.policy_sha256 != canonical_policy.policy_sha256
            and not bool(governance["drawdown_lock_active"])
        ):
            raise ProductionRiskError(
                "requested policy is not the active durable risk stage"
            )
        snapshot = self._risk_snapshot(
            truth=truth,
            governance=governance,
            session_date=session.session_date,
            observed_at_utc=truth.completed_at_utc,
            start_of_day_equity=truth.account.last_equity,
            symbol=V8_UNIVERSE[0],
            policy=effective_policy,
        )
        return self._persist_anchor(session, snapshot)

    def capture_decision_snapshot(
        self,
        startup_anchor: RiskBudgetSnapshot,
        symbol: str,
        decision_at_utc: datetime,
    ) -> RiskBudgetSnapshot:
        if not isinstance(startup_anchor, RiskBudgetSnapshot):
            raise TypeError("startup_anchor must be a RiskBudgetSnapshot")
        self._canonical_policy(startup_anchor.policy)
        symbol = require_symbol(symbol)
        if symbol not in V8_UNIVERSE:
            raise ProductionRiskError(
                "decision symbol is outside the fixed V8 universe"
            )
        lower_bound = require_utc(decision_at_utc, "decision_at_utc")
        persisted, session_payload = self._load_anchor(startup_anchor.session_date)
        if persisted.snapshot_sha256 != startup_anchor.snapshot_sha256:
            raise ProductionRiskError(
                "decision startup anchor is not the immutable session anchor"
            )
        session_open = _parse_utc(session_payload.get("open_utc"), "session open")
        session_close = _parse_utc(session_payload.get("close_utc"), "session close")
        if not session_open <= lower_bound < session_close:
            raise ProductionRiskError(
                "decision risk lower bound is outside official RTH"
            )
        truth = self._read_and_reconcile()
        governance, _ = self._apply_account_governance(
            truth,
            session_date=startup_anchor.session_date,
            requested_policy=None,
        )
        if self.store.is_frozen:
            raise ProductionRiskError("core order store is frozen")
        if truth.account.status.upper() != "ACTIVE":
            raise ProductionRiskError("paper account status is not active")
        observed = max(
            lower_bound, truth.completed_at_utc, truth.account.observed_at_utc
        )
        if observed >= session_close:
            raise ProductionRiskError(
                "decision risk capture completed outside official RTH"
            )
        policy = self._policy_for_hash(governance["risk_policy_sha256"])
        return self._risk_snapshot(
            truth=truth,
            governance=governance,
            session_date=startup_anchor.session_date,
            observed_at_utc=observed,
            start_of_day_equity=startup_anchor.start_of_day_equity,
            symbol=symbol,
            policy=policy,
        )

    def capture_management_snapshot(
        self,
        startup_anchor: RiskBudgetSnapshot,
        symbol: str,
        observed_not_before_utc: datetime,
    ) -> RiskBudgetSnapshot:
        """Reconcile post-entry risk for the session management loop.

        This is intentionally the same strict read-only capture as a decision
        snapshot, but its name makes the post-entry contract explicit: open
        positions, partial fills, and pending orders are permitted and reserved
        conservatively.  No broker mutation capability is exposed.
        """

        return self.capture_decision_snapshot(
            startup_anchor,
            symbol,
            observed_not_before_utc,
        )

    def record_completed_clean_session(
        self,
        session: MarketSession,
    ) -> Mapping[str, object]:
        """Record one distinct completed, flat, reconciled official session.

        The session engine should call this only after its own terminal clean
        report is durable.  This method independently rechecks current broker
        and ledger truth, requires the official close to have passed, and never
        clears a five-percent safe-disabled state.  Five chronological clean
        sessions clear a three-percent lock, with PAPER_CANARY retained.
        """

        self._require_official_session(session)
        truth = self._read_and_reconcile()
        if truth.completed_at_utc < session.close_utc:
            raise ProductionRiskError(
                "clean session cannot be recorded before official close"
            )
        if truth.open_orders or truth.positions or truth.unresolved_intents:
            raise ProductionRiskError(
                "clean recovery session requires reconciled flat truth"
            )
        if self.store.is_frozen or not truth.account.order_entry_eligible:
            raise ProductionRiskError("clean recovery session account is not healthy")
        state, digest = self._apply_account_governance(
            truth,
            session_date=session.session_date,
            requested_policy=None,
        )
        last_value = state.get("last_completed_clean_session")
        if last_value is not None:
            try:
                last_date = date.fromisoformat(str(last_value))
            except ValueError:
                raise ProductionRiskError(
                    "last clean recovery session is invalid"
                ) from None
            if session.session_date < last_date:
                raise ProductionRiskError(
                    "clean recovery sessions must be chronological"
                )
            if session.session_date == last_date:
                return self._governance_status(state, digest)

        changes: dict[str, object] = {
            "last_completed_clean_session": session.session_date.isoformat(),
        }
        reason = "CLEAN_SESSION_RECORDED"
        if bool(state["drawdown_lock_active"]) and not bool(
            state["safe_disabled_research_only"]
        ):
            triggered = state.get("drawdown_lock_triggered_session")
            if triggered is None or session.session_date < date.fromisoformat(
                str(triggered)
            ):
                raise ProductionRiskError("clean session predates the drawdown lock")
            raw_sessions = state.get("clean_recovery_sessions")
            if not isinstance(raw_sessions, list):
                raise ProductionRiskError(
                    "drawdown recovery session evidence is invalid"
                )
            clean_sessions = [str(value) for value in raw_sessions]
            value = session.session_date.isoformat()
            if value not in clean_sessions:
                clean_sessions.append(value)
            changes["clean_recovery_sessions"] = clean_sessions
            if len(clean_sessions) >= _CLEAN_RECOVERY_SESSIONS:
                canary = paper_canary_policy()
                prior_generation = state.get("promotion_evidence_generation", 0)
                if (
                    isinstance(prior_generation, bool)
                    or not isinstance(prior_generation, int)
                    or prior_generation < 0
                ):
                    raise ProductionRiskError(
                        "promotion evidence generation is invalid"
                    )
                changes.update(
                    {
                        "drawdown_lock_active": False,
                        "active_risk_stage": canary.stage.value,
                        "risk_policy_sha256": canary.policy_sha256,
                        "promotion_evidence_sha256": None,
                        "promotion_evidence_generation": prior_generation + 1,
                        "promotion_evidence_eligible_after_utc": self._clock(),
                    }
                )
                reason = "FIVE_CLEAN_SESSIONS_REENTRY_AT_PAPER_CANARY"
        state, digest = self._transition_governance(
            state,
            digest,
            changes=changes,
            reason=reason,
        )
        return self._governance_status(state, digest)


__all__ = [
    "GOVERNANCE_POINTER_SCHEMA",
    "GOVERNANCE_STATE_SCHEMA",
    "PaperRiskReadClient",
    "ProductionPaperRiskSnapshotSource",
    "ProductionRiskError",
    "STARTUP_ANCHOR_SCHEMA",
    "STARTUP_POINTER_SCHEMA",
]
