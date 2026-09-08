"""Read-only, fail-closed admission for the optional serialized IEX collector.

The fixed admission subprocess may use a GET-only account observer. The
collector and worker consume its immutable proof without constructing clients.
"""

from __future__ import annotations

from contextlib import closing
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
import hashlib
import json
import os
from pathlib import Path
import sqlite3
from typing import Callable, Protocol, Sequence
from zoneinfo import ZoneInfo

from .domain import TERMINAL_ORDER_STATES, canonical_json, finite_decimal
from .autonomy import POLICY_HASH, STRATEGY_ID
from .path_identity import path_has_link_component
from .scanner_stability import ScannerStabilityError, verify_scanner_stability


FLAT_PROOF_MAX_AGE = timedelta(minutes=5)
_NEW_YORK = ZoneInfo("America/New_York")
_PRODUCER = "AAB4_RENDER_SCANNER_GET_ONLY_ADMISSION_V1"
_PROOF_KEYS = frozenset(
    {
        "schema_version",
        "producer_id",
        "policy_hash",
        "strategy_id",
        "session_date",
        "observed_at_utc",
        "status",
        "account_sha256",
        "broker_open_orders",
        "broker_positions",
        "provider_access",
        "broker_write_authority",
        "orders_submitted",
        "execution_lease_active",
        "live_money_authority",
        "receipt_sha256",
    }
)


class ScannerAdmissionError(RuntimeError):
    """The scanner cannot consume the execution lane on this evidence."""


def _read_connection(path: Path) -> sqlite3.Connection:
    if path_has_link_component(path) or not path.is_file():
        raise ScannerAdmissionError("SCANNER_STATE_UNAVAILABLE")
    connection = sqlite3.connect(
        path.resolve().as_uri() + "?mode=ro", uri=True, timeout=1
    )
    connection.execute("PRAGMA query_only=ON")
    # Bound work even for corrupt or unexpectedly large state stores.
    steps = 0

    def bounded() -> int:
        nonlocal steps
        steps += 1
        return int(steps > 2_000)

    connection.set_progress_handler(bounded, 1_000)
    return connection


def _require_idle_control(root: Path) -> None:
    with closing(_read_connection(root / "autonomy" / "phase_work.sqlite3")) as db:
        pending = db.execute(
            "SELECT 1 FROM autonomy_due_work_v1 WHERE state IN ('RUNNING','CLAIMED') "
            "AND phase IN ('premarket','session','session-end','watchdog') LIMIT 1"
        ).fetchone()
    if pending is not None:
        raise ScannerAdmissionError("SCANNER_RECOVERY_PENDING")
    with closing(_read_connection(root / "autonomy" / "autonomy.sqlite3")) as db:
        state = db.execute(
            "SELECT state,policy_hash FROM autonomy_state_v1 WHERE singleton=1"
        ).fetchone()
    if (
        state is None
        or state[1] != POLICY_HASH
        or state[0]
        not in {
            "READ_ONLY_PREFLIGHT",
            "PAPER_LIFECYCLE_VALIDATION",
            "DETERMINISTIC_CANARY_READY",
        }
    ):
        raise ScannerAdmissionError("SCANNER_CONTROL_NOT_IDLE")
    with closing(_read_connection(root / "autonomy" / "session_engine.sqlite3")) as db:
        if (
            db.execute(
                "SELECT 1 FROM autonomous_sessions_v1 WHERE state IN ('ENTRY_ACTIVE','RECOVERY_DUE') LIMIT 1"
            ).fetchone()
            is not None
        ):
            raise ScannerAdmissionError("SCANNER_RECOVERY_PENDING")


def _enrolled_account(root: Path) -> str:
    with closing(_read_connection(root / "core.sqlite3")) as db:
        row = db.execute(
            "SELECT account_id,dedicated FROM account_binding WHERE singleton=1"
        ).fetchone()
    if row is None or row[1] != 1 or not isinstance(row[0], str) or not row[0]:
        raise ScannerAdmissionError("SCANNER_ACCOUNT_NOT_ENROLLED")
    return row[0]


def _proof_path(root: Path, session_date: date) -> Path:
    return root / "research" / "scanner-admission" / f"{session_date.isoformat()}.json"


def _require_flat_receipt(root: Path, now: datetime) -> str:
    path = _proof_path(root, now.astimezone(_NEW_YORK).date())
    if (
        path_has_link_component(path)
        or not path.is_file()
        or path.stat().st_size > 16384
    ):
        raise ScannerAdmissionError("SCANNER_FLAT_PROOF_ABSENT")
    receipt = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(receipt, dict) or set(receipt) != _PROOF_KEYS:
        raise ScannerAdmissionError("SCANNER_FLAT_PROOF_INVALID")
    material = {key: value for key, value in receipt.items() if key != "receipt_sha256"}
    expected = hashlib.sha256(canonical_json(material).encode("utf-8")).hexdigest()
    if receipt.get("receipt_sha256") != expected:
        raise ScannerAdmissionError("SCANNER_FLAT_PROOF_INVALID")
    observed = datetime.fromisoformat(str(receipt.get("observed_at_utc")))
    if (
        observed.tzinfo is None
        or not timedelta(0) <= now - observed <= FLAT_PROOF_MAX_AGE
    ):
        raise ScannerAdmissionError("SCANNER_FLAT_PROOF_STALE")
    if (
        receipt.get("schema_version") != "render-scanner-flat-proof-v1"
        or receipt.get("producer_id") != _PRODUCER
        or receipt.get("policy_hash") != POLICY_HASH
        or receipt.get("strategy_id") != STRATEGY_ID
        or receipt.get("session_date") != now.astimezone(_NEW_YORK).date().isoformat()
        or receipt.get("status") != "RECONCILED_FLAT"
        or receipt.get("account_sha256")
        != hashlib.sha256(_enrolled_account(root).encode()).hexdigest()
        or receipt.get("broker_open_orders") != 0
        or receipt.get("broker_positions") != 0
        or any(
            type(receipt.get(key)) is not int
            for key in ("broker_open_orders", "broker_positions", "orders_submitted")
        )
        or receipt.get("broker_write_authority") != "NONE"
        or receipt.get("provider_access") != "GET_ONLY"
        or receipt.get("orders_submitted") != 0
        or receipt.get("execution_lease_active") is not False
        or receipt.get("live_money_authority") != "STRUCTURALLY_FORBIDDEN"
    ):
        raise ScannerAdmissionError("SCANNER_FLAT_PROOF_NOT_RECONCILED")
    return expected


def _require_idle_core(root: Path, now: datetime) -> None:
    with closing(_read_connection(root / "core.sqlite3")) as db:
        freeze = db.execute(
            "SELECT frozen FROM system_state WHERE singleton=1"
        ).fetchone()
        if freeze is None or freeze[0] != 0:
            raise ScannerAdmissionError("SCANNER_FREEZE_OR_RECOVERY_PENDING")
        terminal = tuple(state.value for state in TERMINAL_ORDER_STATES)
        if (
            db.execute(
                "SELECT 1 FROM order_intents WHERE state IS NULL OR state NOT IN ("
                + ",".join("?" for _ in terminal)
                + ") LIMIT 1",
                terminal,
            ).fetchone()
            is not None
        ):
            raise ScannerAdmissionError("SCANNER_OWNED_ORDER_PENDING")
        if (
            db.execute(
                "SELECT 1 FROM outbox WHERE status IN ('ready','claimed') LIMIT 1"
            ).fetchone()
            is not None
        ):
            raise ScannerAdmissionError("SCANNER_OWNED_ORDER_PENDING")
        if (
            db.execute(
                "SELECT 1 FROM leases WHERE expires_at_utc>? LIMIT 1",
                (now.isoformat(),),
            ).fetchone()
            is not None
        ):
            raise ScannerAdmissionError("SCANNER_EXECUTION_LEASE_PENDING")
        rows = db.execute(
            "SELECT run_id,symbol,side,quantity FROM owned_fills WHERE busted=0 LIMIT 10001"
        ).fetchall()
        if len(rows) > 10000:
            raise ScannerAdmissionError("SCANNER_STATE_CAPACITY_EXCEEDED")
        quantities: dict[tuple[str, str], Decimal] = {}
        for run, symbol, side, raw_quantity in rows:
            quantity = finite_decimal(raw_quantity, "owned quantity", positive=True)
            if side not in {"buy", "sell"}:
                raise ScannerAdmissionError("SCANNER_OWNERSHIP_INVALID")
            key = (run, symbol)
            quantities[key] = quantities.get(key, Decimal(0)) + (
                quantity if side == "buy" else -quantity
            )
        if any(quantities.values()):
            raise ScannerAdmissionError("SCANNER_OWNED_EXPOSURE_PENDING")


def scanner_local_admission(state_root: Path, *, now: datetime) -> dict[str, object]:
    """Return sanitized admission or a truthful safe skip, never create state."""

    try:
        if now.tzinfo is None:
            raise ScannerAdmissionError("SCANNER_CLOCK_INVALID")
        now = now.astimezone(UTC)
        root = Path(state_root)
        stability = verify_scanner_stability(root, now=now)
        _require_probe_idle(root, now)
        return {
            "status": "SCANNER_LOCAL_ADMITTED",
            "reason_code": "VERIFIED_IDLE_AND_STABLE",
            "stability_artifact_sha256": stability["artifact_sha256"],
        }
    except ScannerAdmissionError as exc:
        return {"status": "SCANNER_SKIPPED", "reason_code": str(exc)}
    except ScannerStabilityError as exc:
        return {"status": "SCANNER_SKIPPED", "reason_code": exc.reason_code}
    except Exception:
        return {"status": "SCANNER_SKIPPED", "reason_code": "SCANNER_PROOF_UNAVAILABLE"}


def _require_probe_idle(root: Path, now: datetime) -> None:
    from .render_shutdown import require_render_shutdown_fence

    if path_has_link_component(root):
        raise ScannerAdmissionError("SCANNER_STATE_UNAVAILABLE")
    if require_render_shutdown_fence(root) is not None:
        raise ScannerAdmissionError("SCANNER_CLEANUP_PENDING")
    _require_idle_control(root)
    _require_idle_core(root, now)
    _enrolled_account(root)


def scanner_admission(state_root: Path, *, now: datetime) -> dict[str, object]:
    local = scanner_local_admission(state_root, now=now)
    if local["status"] != "SCANNER_LOCAL_ADMITTED":
        return local
    try:
        flat_sha256 = _require_flat_receipt(Path(state_root), now)
        return {
            **local,
            "status": "SCANNER_ADMITTED",
            "reason_code": "VERIFIED_FLAT_AND_STABLE",
            "flat_receipt_sha256": flat_sha256,
        }
    except ScannerAdmissionError as exc:
        return {"status": "SCANNER_SKIPPED", "reason_code": str(exc)}
    except Exception:
        return {"status": "SCANNER_SKIPPED", "reason_code": "SCANNER_PROOF_UNAVAILABLE"}


class ReadOnlyAccountObserver(Protocol):
    def get_account(self) -> object: ...
    def list_open_orders(self) -> Sequence[object]: ...
    def list_positions(self) -> Sequence[object]: ...


def _observe_and_publish(
    root: Path,
    *,
    session_date: date,
    observer: ReadOnlyAccountObserver,
    clock: Callable[[], datetime],
) -> dict[str, object]:
    before = clock()
    if before.tzinfo is None or before.astimezone(_NEW_YORK).date() != session_date:
        raise ScannerAdmissionError("SCANNER_CLOCK_INVALID")
    account_id = _enrolled_account(root)
    account = observer.get_account()
    if (
        getattr(account, "account_id", None) != account_id
        or getattr(account, "status", None) != "ACTIVE"
        or getattr(account, "trading_blocked", True) is not False
        or getattr(account, "account_blocked", True) is not False
    ):
        raise ScannerAdmissionError("SCANNER_ACCOUNT_NOT_RECONCILED")
    if observer.list_open_orders() or observer.list_positions():
        raise ScannerAdmissionError("SCANNER_BROKER_NOT_FLAT")
    observed = clock()
    if observed.tzinfo is None or not timedelta(0) <= observed - before <= timedelta(
        seconds=45
    ):
        raise ScannerAdmissionError("SCANNER_OBSERVATION_STALE")
    _require_probe_idle(root, observed)
    if _enrolled_account(root) != account_id:
        raise ScannerAdmissionError("SCANNER_ACCOUNT_NOT_RECONCILED")
    material = {
        "schema_version": "render-scanner-flat-proof-v1",
        "producer_id": _PRODUCER,
        "policy_hash": POLICY_HASH,
        "strategy_id": STRATEGY_ID,
        "session_date": session_date.isoformat(),
        "observed_at_utc": observed.astimezone(UTC).isoformat(),
        "status": "RECONCILED_FLAT",
        "account_sha256": hashlib.sha256(account_id.encode()).hexdigest(),
        "broker_open_orders": 0,
        "broker_positions": 0,
        "provider_access": "GET_ONLY",
        "broker_write_authority": "NONE",
        "orders_submitted": 0,
        "execution_lease_active": False,
        "live_money_authority": "STRUCTURALLY_FORBIDDEN",
    }
    document = {
        **material,
        "receipt_sha256": hashlib.sha256(canonical_json(material).encode()).hexdigest(),
    }
    path = _proof_path(root, session_date)
    if path_has_link_component(path):
        raise ScannerAdmissionError("SCANNER_PROOF_PATH_UNSAFE")
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("xb") as stream:
        stream.write((canonical_json(document) + "\n").encode())
        stream.flush()
        os.fsync(stream.fileno())
    return document


def main() -> int:
    """Fixed, separately supervised pure-REST admission probe entrypoint."""
    from .render_host_contract import (
        RENDER_REPOSITORY_ROOT,
        RENDER_STATE_ROOT,
        require_render_runtime_contract,
    )
    from .render_cohort_capture import _render_market_data_credentials
    from .autonomy_runtime import load_production_runtime_v9_binding
    import argparse

    parser = argparse.ArgumentParser(
        description="fixed Render scanner GET-only admission"
    )
    parser.add_argument("--session-date", type=date.fromisoformat, required=True)
    args = parser.parse_args()
    failure_reason = "ADMISSION_HOST_CONTRACT_UNAVAILABLE"
    try:
        require_render_runtime_contract(RENDER_STATE_ROOT)
        failure_reason = "ADMISSION_SOURCE_BINDING_UNAVAILABLE"
        load_production_runtime_v9_binding(repository_root=RENDER_REPOSITORY_ROOT)
        now = datetime.now(UTC)
        local_now = now.astimezone(_NEW_YORK)
        opening = datetime.combine(
            args.session_date, datetime.min.time(), tzinfo=_NEW_YORK
        ).replace(hour=9)
        if local_now.date() != args.session_date or not timedelta(
            0
        ) <= local_now - opening <= timedelta(minutes=5):
            raise ScannerAdmissionError("ADMISSION_START_GRACE_EXPIRED")
        failure_reason = "ADMISSION_LOCAL_STATE_UNAVAILABLE"
        _require_probe_idle(RENDER_STATE_ROOT, now)
        failure_reason = "ADMISSION_CREDENTIAL_PROOF_UNAVAILABLE"
        api_key, secret_key = _render_market_data_credentials()
        from .broker import AlpacaPaperPreflightClient

        failure_reason = "ADMISSION_BROKER_OBSERVATION_FAILED"
        _observe_and_publish(
            RENDER_STATE_ROOT,
            session_date=args.session_date,
            observer=AlpacaPaperPreflightClient(api_key=api_key, secret_key=secret_key),
            clock=lambda: datetime.now(UTC),
        )
        return 0
    except ScannerAdmissionError as exc:
        failure_reason = str(exc)
    except Exception:
        pass
    try:
        from .render_scanner_state import record

        scheduled = datetime.combine(
            args.session_date, datetime.min.time(), tzinfo=_NEW_YORK
        ).replace(hour=9)
        record(
            RENDER_STATE_ROOT / "render_schedule.sqlite3",
            scheduled_for_utc=scheduled,
            status="ADMISSION_PROBE_FAILED",
            reason_code=failure_reason,
            now=datetime.now(UTC),
        )
    except Exception:
        pass
    return 2
