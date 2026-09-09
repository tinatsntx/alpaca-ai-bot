"""Process-local Render cancellation and durable restart reconciliation fence."""

from __future__ import annotations

import hashlib
import json
import os
import re
import signal
import sqlite3
import stat
import threading
from contextlib import closing, contextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Iterator, Mapping


_STOP = threading.Event()
_CHILD_LOCK = threading.RLock()
_ACTIVE_NESTED_CHILDREN = 0
_ACTIVE_NESTED_CHILD_PID: int | None = None


class RenderShutdownError(RuntimeError):
    """Render shutdown state or its durable receipt did not verify."""


_RENDER_PRE_STACK_INTERRUPTION_REASON = (
    "SESSION_ENGINE_EXCEPTION_BEFORE_STACK_REFERENCE_ACQUIRED_"
    "_RenderPhaseInterrupted"
)


def request_render_shutdown() -> None:
    _STOP.set()
    with _CHILD_LOCK:
        child_pid = _ACTIVE_NESTED_CHILD_PID
    if child_pid is not None:
        try:
            os.kill(child_pid, signal.SIGTERM)
        except ProcessLookupError:
            pass


def render_shutdown_requested() -> bool:
    return _STOP.is_set()


def reset_render_shutdown_for_test() -> None:
    """Reset only process-local state; production never calls this function."""

    global _ACTIVE_NESTED_CHILD_PID, _ACTIVE_NESTED_CHILDREN
    _STOP.clear()
    with _CHILD_LOCK:
        _ACTIVE_NESTED_CHILDREN = 0
        _ACTIVE_NESTED_CHILD_PID = None


class NestedRenderChild:
    """Bind a just-spawned nested CLI to the parent shutdown request."""

    def started(self, pid: int) -> None:
        global _ACTIVE_NESTED_CHILD_PID
        if pid <= 0:
            raise RenderShutdownError("Render nested child PID differs")
        with _CHILD_LOCK:
            if _ACTIVE_NESTED_CHILDREN != 1 or _ACTIVE_NESTED_CHILD_PID is not None:
                raise RenderShutdownError("Render nested child state differs")
            _ACTIVE_NESTED_CHILD_PID = pid
            shutdown_pending = _STOP.is_set()
        # SIGTERM can arrive after the parent declares a spawn in progress but
        # before Popen returns. The new child missed that group signal, so
        # deliver it before the caller can accept the child's result.
        if shutdown_pending:
            try:
                os.kill(pid, signal.SIGTERM)
            except ProcessLookupError:
                pass

    def finished(self, pid: int) -> None:
        global _ACTIVE_NESTED_CHILD_PID
        with _CHILD_LOCK:
            if _ACTIVE_NESTED_CHILD_PID == pid:
                _ACTIVE_NESTED_CHILD_PID = None


@contextmanager
def nested_render_child() -> Iterator[NestedRenderChild]:
    global _ACTIVE_NESTED_CHILD_PID, _ACTIVE_NESTED_CHILDREN
    with _CHILD_LOCK:
        if _ACTIVE_NESTED_CHILDREN != 0 or _ACTIVE_NESTED_CHILD_PID is not None:
            raise RenderShutdownError("concurrent Render nested children are forbidden")
        _ACTIVE_NESTED_CHILDREN += 1
    child = NestedRenderChild()
    try:
        yield child
    finally:
        with _CHILD_LOCK:
            _ACTIVE_NESTED_CHILD_PID = None
            _ACTIVE_NESTED_CHILDREN -= 1


def nested_render_child_active() -> bool:
    with _CHILD_LOCK:
        return _ACTIVE_NESTED_CHILDREN > 0


def _canonical(value: Mapping[str, object]) -> bytes:
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
        allow_nan=False,
    ).encode("ascii")


def _fsync_directory(directory: Path) -> None:
    """Durably publish a replace or unlink on POSIX; remain portable in tests."""

    flags = os.O_RDONLY | int(getattr(os, "O_DIRECTORY", 0))
    try:
        descriptor = os.open(directory, flags)
    except OSError:
        return
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def _atomic_private(path: Path, raw: bytes) -> None:
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    try:
        with temporary.open("xb") as stream:
            stream.write(raw)
            stream.flush()
            os.fsync(stream.fileno())
        temporary.chmod(0o600)
        os.replace(temporary, path)
        _fsync_directory(path.parent)
    finally:
        try:
            temporary.unlink()
        except FileNotFoundError:
            pass


def write_render_shutdown_receipt(
    state_root: Path,
    *,
    phase: str,
    source: str,
    orders_submitted: int | None,
) -> dict[str, object]:
    """Persist an interruption without inferring broker truth or flatness."""

    material: dict[str, object] = {
        "schema_version": 1,
        "receipt_type": "AAB4_RENDER_INTERRUPTED_SESSION_V1",
        "status": "RECONCILIATION_REQUIRED",
        "observed_at_utc": datetime.now(UTC).isoformat(),
        "phase": phase,
        "source": source,
        "owner_scoped_reconciliation_required": True,
        "flatness_inferred": False,
        "orders_submitted": orders_submitted,
        "live_money_authority": "STRUCTURALLY_FORBIDDEN",
    }
    receipt_sha256 = hashlib.sha256(_canonical(material)).hexdigest()
    document = {**material, "receipt_sha256": receipt_sha256}
    raw = _canonical(document) + b"\n"
    directory = Path(state_root).resolve() / "render-shutdown"
    immutable = directory / f"{receipt_sha256}.json"
    if immutable.exists():
        if immutable.is_symlink() or immutable.read_bytes() != raw:
            raise RenderShutdownError("Render shutdown receipt identity differs")
    else:
        _atomic_private(immutable, raw)
    _atomic_private(directory / "latest.json", raw)
    return document


def require_render_shutdown_fence(state_root: Path) -> dict[str, object] | None:
    """Validate and return the latest persistent reconciliation requirement."""

    directory = Path(state_root).resolve() / "render-shutdown"
    latest = directory / "latest.json"
    if not latest.exists():
        return None
    try:
        metadata = latest.lstat()
        raw = latest.read_bytes()
        document = json.loads(raw.decode("ascii"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise RenderShutdownError("Render shutdown fence is unreadable") from exc
    if (
        latest.is_symlink()
        or not latest.is_file()
        or metadata.st_uid != int(getattr(os, "geteuid")())
        or metadata.st_gid != int(getattr(os, "getegid")())
        or metadata.st_nlink != 1
        or stat.S_IMODE(metadata.st_mode) != 0o600
        or not isinstance(document, dict)
        or set(document)
        != {
            "flatness_inferred",
            "live_money_authority",
            "observed_at_utc",
            "orders_submitted",
            "owner_scoped_reconciliation_required",
            "phase",
            "receipt_sha256",
            "receipt_type",
            "schema_version",
            "source",
            "status",
        }
    ):
        raise RenderShutdownError("Render shutdown fence shape differs")
    material = {key: value for key, value in document.items() if key != "receipt_sha256"}
    claimed = document.get("receipt_sha256")
    immutable = directory / f"{claimed}.json"
    if (
        claimed != hashlib.sha256(_canonical(material)).hexdigest()
        or document.get("status") != "RECONCILIATION_REQUIRED"
        or document.get("owner_scoped_reconciliation_required") is not True
        or document.get("flatness_inferred") is not False
        or document.get("live_money_authority") != "STRUCTURALLY_FORBIDDEN"
        or not immutable.is_file()
        or immutable.is_symlink()
        or immutable.read_bytes() != raw
        or stat.S_IMODE(immutable.lstat().st_mode) != 0o600
    ):
        raise RenderShutdownError("Render shutdown fence identity differs")
    return document


def resolve_render_shutdown_fence(
    state_root: Path,
    *,
    trusted_recovery_receipt_sha256: str,
) -> dict[str, object]:
    """Close only after the trusted owner-scoped lifecycle proves recovery."""

    pending = require_render_shutdown_fence(state_root)
    if pending is None:
        raise RenderShutdownError("Render shutdown fence is absent")
    if re.fullmatch(r"[0-9a-f]{64}", trusted_recovery_receipt_sha256) is None:
        raise RenderShutdownError("Render trusted recovery receipt differs")
    material: dict[str, object] = {
        "schema_version": 1,
        "receipt_type": "AAB4_RENDER_SHUTDOWN_RECOVERY_V1",
        "status": "RECOVERY_PROVEN",
        "observed_at_utc": datetime.now(UTC).isoformat(),
        "interrupted_receipt_sha256": pending["receipt_sha256"],
        "trusted_recovery_receipt_sha256": trusted_recovery_receipt_sha256,
        "owner_scoped_reconciliation_proven": True,
        "flatness_inferred": False,
        "live_money_authority": "STRUCTURALLY_FORBIDDEN",
    }
    receipt_sha256 = hashlib.sha256(_canonical(material)).hexdigest()
    document = {**material, "receipt_sha256": receipt_sha256}
    raw = _canonical(document) + b"\n"
    directory = Path(state_root).resolve() / "render-shutdown"
    _atomic_private(directory / f"recovery-{receipt_sha256}.json", raw)
    (directory / "latest.json").unlink()
    _fsync_directory(directory)
    return document


def resolve_render_shutdown_no_exposure_fence(
    state_root: Path,
    *,
    interrupted_receipt_sha256: str,
    trusted_phase_receipt_sha256: str,
    no_exposure_proof_sha256: str,
) -> dict[str, object]:
    """Close a fence only after a durable no-execution proof was committed."""

    for value in (
        interrupted_receipt_sha256,
        trusted_phase_receipt_sha256,
        no_exposure_proof_sha256,
    ):
        if re.fullmatch(r"[0-9a-f]{64}", value) is None:
            raise RenderShutdownError("Render no-exposure recovery identity differs")
    pending = require_render_shutdown_fence(state_root)
    if pending is None or pending.get("receipt_sha256") != interrupted_receipt_sha256:
        raise RenderShutdownError("Render no-exposure recovery fence differs")
    _require_no_exposure_proof_artifacts(
        state_root,
        interrupted_receipt_sha256=interrupted_receipt_sha256,
        trusted_phase_receipt_sha256=trusted_phase_receipt_sha256,
        no_exposure_proof_sha256=no_exposure_proof_sha256,
        require_original_controller=True,
    )
    material: dict[str, object] = {
        "schema_version": 1,
        "receipt_type": "AAB4_RENDER_SHUTDOWN_NO_EXPOSURE_RECOVERY_V1",
        "status": "NO_EXECUTION_RECONCILIATION_PROVEN",
        "observed_at_utc": datetime.now(UTC).isoformat(),
        "interrupted_receipt_sha256": interrupted_receipt_sha256,
        "trusted_phase_receipt_sha256": trusted_phase_receipt_sha256,
        "no_exposure_proof_sha256": no_exposure_proof_sha256,
        "no_exposure_reconciliation_proven": True,
        "owner_scoped_reconciliation_proven": False,
        "flatness_observed": True,
        "flatness_inferred": False,
        "live_money_authority": "STRUCTURALLY_FORBIDDEN",
    }
    receipt_sha256 = hashlib.sha256(_canonical(material)).hexdigest()
    document = {**material, "receipt_sha256": receipt_sha256}
    raw = _canonical(document) + b"\n"
    directory = Path(state_root).resolve() / "render-shutdown"
    _atomic_private(directory / f"no-exposure-recovery-{receipt_sha256}.json", raw)
    _atomic_private(directory / "latest-no-exposure-recovery.json", raw)
    _require_no_exposure_proof_artifacts(
        state_root,
        interrupted_receipt_sha256=interrupted_receipt_sha256,
        trusted_phase_receipt_sha256=trusted_phase_receipt_sha256,
        no_exposure_proof_sha256=no_exposure_proof_sha256,
        require_original_controller=True,
    )
    stable_fence = require_render_shutdown_fence(state_root)
    if (
        stable_fence is None
        or stable_fence.get("receipt_sha256") != interrupted_receipt_sha256
    ):
        raise RenderShutdownError("Render no-exposure recovery fence changed")
    (directory / "latest.json").unlink()
    _fsync_directory(directory)
    return document


def _require_no_exposure_proof_artifacts(
    state_root: Path,
    *,
    interrupted_receipt_sha256: str,
    trusted_phase_receipt_sha256: str,
    no_exposure_proof_sha256: str,
    require_original_controller: bool,
) -> None:
    """Open and cross-bind the phase receipt and immutable session proof."""

    root = Path(state_root).resolve()
    database = root / "autonomy" / "phase_work.sqlite3"
    if database.is_symlink() or not database.is_file():
        raise RenderShutdownError("Render trusted phase receipt is unavailable")
    try:
        with closing(sqlite3.connect(database)) as connection:
            integrity = connection.execute("PRAGMA quick_check").fetchall()
            row = connection.execute(
                "SELECT receipt_json FROM autonomy_phase_receipts_v1 "
                "WHERE receipt_sha256=?",
                (trusted_phase_receipt_sha256,),
            ).fetchone()
    except sqlite3.Error as exc:
        raise RenderShutdownError("Render trusted phase receipt is unreadable") from exc
    if len(integrity) != 1 or str(integrity[0][0]).lower() != "ok" or row is None:
        raise RenderShutdownError("Render trusted phase receipt differs")
    try:
        receipt = json.loads(str(row[0]))
    except json.JSONDecodeError as exc:
        raise RenderShutdownError("Render trusted phase receipt is invalid") from exc
    receipt_material = (
        {key: value for key, value in receipt.items() if key != "receipt_sha256"}
        if isinstance(receipt, dict)
        else {}
    )
    if (
        not isinstance(receipt, dict)
        or receipt.get("receipt_sha256") != trusted_phase_receipt_sha256
        or hashlib.sha256(_canonical(receipt_material)).hexdigest()
        != trusted_phase_receipt_sha256
        or receipt.get("phase") != "watchdog"
        or receipt.get("status") != "NO_EXECUTION_RECONCILIATION_PROVEN"
        or receipt.get("reason_code") != "RENDER_SHUTDOWN_NO_EXPOSURE_PROVEN"
        or receipt.get("source_state") != "NO_NEW_ENTRIES"
        or receipt.get("target_state") is not None
        or receipt.get("workflow")
        != "get-only-render-shutdown-no-exposure-recovery"
        or receipt.get("broker_clients_created") != 1
        or receipt.get("orders_submitted") != 0
        or receipt.get("execution_lease_active") is not False
        or receipt.get("full_autonomy_proven") is not False
        or receipt.get("durable_lifecycle_proven") is not False
        or receipt.get("execution_profile") != "NO_ORDER_AUTHORITY"
        or receipt.get("percentage_risk_authority") is not False
        or receipt.get("shutdown_no_exposure_proven") is not True
        or receipt.get("shutdown_no_exposure_proof_sha256")
        != no_exposure_proof_sha256
        or receipt.get("interrupted_shutdown_receipt_sha256")
        != interrupted_receipt_sha256
        or receipt.get("live_money_authority") != "STRUCTURALLY_FORBIDDEN"
    ):
        raise RenderShutdownError("Render trusted phase receipt differs")

    proof = (
        root
        / "autonomy"
        / "session_evidence"
        / "render_shutdown_no_exposure"
        / no_exposure_proof_sha256[:2]
        / f"{no_exposure_proof_sha256}.json"
    )
    try:
        metadata = proof.lstat()
        raw = proof.read_bytes()
        document = json.loads(raw.decode("utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise RenderShutdownError("Render no-exposure proof is unreadable") from exc
    payload = document.get("payload") if isinstance(document, dict) else None
    session_terminal_reason = payload.get("session_terminal_reason") if isinstance(payload, dict) else None
    if (
        proof.is_symlink()
        or not proof.is_file()
        or metadata.st_uid != int(getattr(os, "geteuid")())
        or metadata.st_gid != int(getattr(os, "getegid")())
        or metadata.st_nlink != 1
        or stat.S_IMODE(metadata.st_mode) != 0o600
        or len(raw) > 4 * 1024 * 1024
        or hashlib.sha256(raw).hexdigest() != no_exposure_proof_sha256
        or not isinstance(document, dict)
        or set(document)
        != {"schema_version", "kind", "payload", "live_money_authority"}
        or document.get("schema_version") != "autonomous_paper_session_evidence_v1"
        or document.get("kind") != "render_shutdown_no_exposure"
        or document.get("live_money_authority") != "STRUCTURALLY_FORBIDDEN"
        or not isinstance(payload, dict)
        or payload.get("interrupted_receipt_sha256")
        != interrupted_receipt_sha256
        or payload.get("controller_state") != "NO_NEW_ENTRIES"
        or payload.get("controller_reason_code")
        != "RENDER_SHUTDOWN_RECONCILIATION_REQUIRED"
        or payload.get("session_state") != "BLOCKED_SAFE"
        or session_terminal_reason
        not in {
            "SESSION_CONTROLLER_AUTHORITY_REVOKED",
            _RENDER_PRE_STACK_INTERRUPTION_REASON,
        }
        or payload.get("all_candidate_and_risk_fields_absent") is not True
        or payload.get("exact_run_intents") != 0
        or payload.get("exact_run_owned_positions") != 0
        or payload.get("core_freeze_reason") is not None
        or payload.get("writer_lease_present") is not False
        or payload.get("broker_positions") != 0
        or payload.get("open_orders") != 0
        or payload.get("unresolved_intents") != 0
        or payload.get("order_intents_created") != 0
        or payload.get("client_order_ids_created") != 0
        or payload.get("orders_submitted") != 0
        or payload.get("orders_canceled") != 0
        or payload.get("orders_replaced") != 0
        or payload.get("position_mutations") != 0
        or payload.get("paper_host") != "https://paper-api.alpaca.markets"
        or payload.get("broker_write_authority") != "NONE"
        or payload.get("live_money_authority") != "STRUCTURALLY_FORBIDDEN"
    ):
        raise RenderShutdownError("Render no-exposure proof differs")
    if session_terminal_reason == _RENDER_PRE_STACK_INTERRUPTION_REASON:
        _require_render_pre_stack_receipt(root, payload)

    controller_database = root / "autonomy" / "autonomy.sqlite3"
    session_database = root / "autonomy" / "session_engine.sqlite3"
    if (
        controller_database.is_symlink()
        or not controller_database.is_file()
        or session_database.is_symlink()
        or not session_database.is_file()
    ):
        raise RenderShutdownError("Render no-exposure durable state is unavailable")
    try:
        with closing(sqlite3.connect(controller_database)) as connection:
            controller_integrity = connection.execute("PRAGMA quick_check").fetchall()
            controller = connection.execute(
                "SELECT state,revision,last_reason_code FROM autonomy_state_v1 "
                "WHERE singleton=1"
            ).fetchall()
        with closing(sqlite3.connect(session_database)) as connection:
            session_integrity = connection.execute("PRAGMA quick_check").fetchall()
            sessions = connection.execute(
                "SELECT run_id,session_date,revision,state,terminal_reason,"
                "receipt_sha256,selected_symbol,selected_signal_event_id,"
                "selected_signal_created_at_utc,locked_symbols_json,"
                "last_candidate_lock_sha256,last_candidate_release_sha256,"
                "risk_snapshot_sha256,risk_request_sha256,risk_decision_sha256,"
                "source_candidate_sha256,candidate_proof_sha256,approved_quantity "
                "FROM autonomous_sessions_v1 WHERE run_id=? AND session_date=?",
                (payload.get("run_id"), payload.get("session_date")),
            ).fetchall()
    except sqlite3.Error as exc:
        raise RenderShutdownError("Render no-exposure durable state is unreadable") from exc
    original_revision = payload.get("controller_revision")
    recovery_controller_states = {
        (
            "NO_NEW_ENTRIES",
            "RENDER_SHUTDOWN_RECONCILIATION_REQUIRED",
        ): 0,
        (
            "RECONCILE",
            "RENDER_SHUTDOWN_NO_EXPOSURE_RECONCILIATION_STARTED",
        ): 1,
        (
            "OWNER_SCOPED_CANCEL_OR_EXIT_WHEN_REQUIRED",
            "RENDER_SHUTDOWN_NO_EXPOSURE_OWNERSHIP_VERIFIED",
        ): 2,
        (
            "SAFE_DISABLED_STATE",
            "RENDER_SHUTDOWN_NO_EXPOSURE_SAFE_DISABLED",
        ): 3,
    }
    controller_key = (controller[0][0], controller[0][2]) if controller else None
    controller_matches = bool(
        isinstance(original_revision, int)
        and not isinstance(original_revision, bool)
        and (
            (
                require_original_controller
                and controller_key
                == (
                    payload.get("controller_state"),
                    payload.get("controller_reason_code"),
                )
                and controller[0][1] == original_revision
            )
            or (
                not require_original_controller
                and controller_key in recovery_controller_states
                and controller[0][1]
                == original_revision + recovery_controller_states[controller_key]
            )
        )
    )
    if (
        len(controller_integrity) != 1
        or str(controller_integrity[0][0]).lower() != "ok"
        or len(controller) != 1
        or not controller_matches
        or len(session_integrity) != 1
        or str(session_integrity[0][0]).lower() != "ok"
        or len(sessions) != 1
        or sessions[0][0] != payload.get("run_id")
        or sessions[0][1] != payload.get("session_date")
        or sessions[0][2] != payload.get("session_revision")
        or sessions[0][3] != "BLOCKED_SAFE"
        or sessions[0][4] != session_terminal_reason
        or sessions[0][5] != payload.get("session_receipt_sha256")
        or sessions[0][9] != "[]"
        or any(value is not None for value in (*sessions[0][6:9], *sessions[0][10:]))
    ):
        raise RenderShutdownError("Render no-exposure durable state differs")


def _require_render_pre_stack_receipt(
    root: Path,
    proof_payload: Mapping[str, object],
) -> None:
    """Re-open the exact pre-stack receipt and failure before clearing a fence."""

    receipt_sha256 = proof_payload.get("session_receipt_sha256")
    if (
        not isinstance(receipt_sha256, str)
        or re.fullmatch(r"[0-9a-f]{64}", receipt_sha256) is None
    ):
        raise RenderShutdownError("Render pre-stack receipt identity differs")
    try:
        from .autonomous_session import ImmutableSessionEvidence

        evidence = ImmutableSessionEvidence(root / "autonomy" / "session_evidence")
        receipt = evidence.read_document("session_receipt", receipt_sha256)
    except Exception as exc:
        raise RenderShutdownError("Render pre-stack receipt is unavailable") from exc
    receipt_payload = receipt.get("payload") if isinstance(receipt, Mapping) else None
    if (
        not isinstance(receipt_payload, Mapping)
        or receipt_payload.get("run_id") != proof_payload.get("run_id")
        or receipt_payload.get("session_date") != proof_payload.get("session_date")
        or receipt_payload.get("status") != "BLOCKED_SAFE"
        or receipt_payload.get("reason_codes") != [_RENDER_PRE_STACK_INTERRUPTION_REASON]
        or receipt_payload.get("selected_symbol") is not None
        or receipt_payload.get("selected_signal_event_id") is not None
        or receipt_payload.get("locked_symbols") != []
        or receipt_payload.get("candidate_lock_count") != 0
        or receipt_payload.get("last_candidate_lock_sha256") is not None
        or receipt_payload.get("last_candidate_release_sha256") is not None
        or receipt_payload.get("broker_mutations") != 0
        or receipt_payload.get("percentage_risk_authority") is not False
        or receipt_payload.get("risk_budget_snapshot_sha256") is not None
        or receipt_payload.get("percentage_risk_request_sha256") is not None
        or receipt_payload.get("percentage_risk_decision_sha256") is not None
        or receipt_payload.get("source_candidate_sha256") is not None
        or receipt_payload.get("candidate_proof_sha256") is not None
        or receipt_payload.get("approved_quantity") is not None
        or receipt_payload.get("live_money_authority") != "STRUCTURALLY_FORBIDDEN"
    ):
        raise RenderShutdownError("Render pre-stack receipt differs")
    references = receipt_payload.get("evidence_references")
    evidence_sha256s = receipt_payload.get("evidence_sha256s")
    allowed_kinds = {
        "bar_batch",
        "candidate_quote_admission",
        "risk_budget_snapshot",
        "session_engine_failure",
        "symbol_data_no_trade",
    }
    if (
        not isinstance(references, list)
        or not isinstance(evidence_sha256s, list)
        or len(evidence_sha256s) != len(references)
        or any(
            not isinstance(item, Mapping)
            or item.get("kind") not in allowed_kinds
            or not isinstance(item.get("sha256"), str)
            for item in references
        )
        or [item["sha256"] for item in references] != evidence_sha256s
        or len(set(evidence_sha256s)) != len(evidence_sha256s)
    ):
        raise RenderShutdownError("Render pre-stack receipt references differ")
    failures = tuple(
        item for item in references if item.get("kind") == "session_engine_failure"
    )
    if len(failures) != 1:
        raise RenderShutdownError("Render pre-stack failure evidence differs")
    try:
        failure = evidence.read_document(
            "session_engine_failure", str(failures[0]["sha256"])
        )
    except Exception as exc:
        raise RenderShutdownError("Render pre-stack failure evidence is unavailable") from exc
    failure_payload = failure.get("payload") if isinstance(failure, Mapping) else None
    if (
        not isinstance(failure_payload, Mapping)
        or failure_payload.get("run_id") != proof_payload.get("run_id")
        or failure_payload.get("session_date") != proof_payload.get("session_date")
        or failure_payload.get("failing_step") != "BEFORE_STACK_REFERENCE_ACQUIRED"
        or failure_payload.get("failure_boundary") != "BEFORE_STACK_FACTORY_INVOCATION"
        or failure_payload.get("exception_class") != "_RenderPhaseInterrupted"
        or failure_payload.get("exception_message_recorded") is not False
        or "raw_provider_payload_recorded" in failure_payload
        or failure_payload.get("broker_stack_reference_acquired") is not False
        or failure_payload.get("broker_stack_construction_status") != "NOT_STARTED"
        or failure_payload.get("broker_mutations") != 0
        or failure_payload.get("timestamp_diagnostics_available") is not False
        or failure_payload.get("timestamp_diagnostics") != {}
    ):
        raise RenderShutdownError("Render pre-stack failure proof differs")


def require_render_shutdown_no_exposure_recovery(
    state_root: Path,
) -> dict[str, object] | None:
    """Validate the latest durable no-execution fence recovery receipt."""

    directory = Path(state_root).resolve() / "render-shutdown"
    latest = directory / "latest-no-exposure-recovery.json"
    if not latest.exists():
        return None
    try:
        metadata = latest.lstat()
        raw = latest.read_bytes()
        document = json.loads(raw.decode("ascii"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise RenderShutdownError(
            "Render no-exposure recovery receipt is unreadable"
        ) from exc
    expected_keys = {
        "flatness_inferred",
        "flatness_observed",
        "interrupted_receipt_sha256",
        "live_money_authority",
        "no_exposure_proof_sha256",
        "no_exposure_reconciliation_proven",
        "observed_at_utc",
        "owner_scoped_reconciliation_proven",
        "receipt_sha256",
        "receipt_type",
        "schema_version",
        "status",
        "trusted_phase_receipt_sha256",
    }
    claimed = document.get("receipt_sha256") if isinstance(document, dict) else None
    immutable = directory / f"no-exposure-recovery-{claimed}.json"
    material = (
        {key: value for key, value in document.items() if key != "receipt_sha256"}
        if isinstance(document, dict)
        else {}
    )
    try:
        observed_at = (
            datetime.fromisoformat(str(document.get("observed_at_utc")))
            if isinstance(document, dict)
            else None
        )
    except (TypeError, ValueError):
        observed_at = None
    if (
        latest.is_symlink()
        or not latest.is_file()
        or metadata.st_uid != int(getattr(os, "geteuid")())
        or metadata.st_gid != int(getattr(os, "getegid")())
        or metadata.st_nlink != 1
        or stat.S_IMODE(metadata.st_mode) != 0o600
        or not isinstance(document, dict)
        or set(document) != expected_keys
        or document.get("schema_version") != 1
        or observed_at is None
        or observed_at.tzinfo is None
        or claimed != hashlib.sha256(_canonical(material)).hexdigest()
        or document.get("receipt_type")
        != "AAB4_RENDER_SHUTDOWN_NO_EXPOSURE_RECOVERY_V1"
        or document.get("status") != "NO_EXECUTION_RECONCILIATION_PROVEN"
        or document.get("no_exposure_reconciliation_proven") is not True
        or document.get("owner_scoped_reconciliation_proven") is not False
        or document.get("flatness_observed") is not True
        or document.get("flatness_inferred") is not False
        or document.get("live_money_authority") != "STRUCTURALLY_FORBIDDEN"
        or any(
            re.fullmatch(r"[0-9a-f]{64}", str(document.get(key))) is None
            for key in (
                "interrupted_receipt_sha256",
                "trusted_phase_receipt_sha256",
                "no_exposure_proof_sha256",
                "receipt_sha256",
            )
        )
        or not immutable.is_file()
        or immutable.is_symlink()
        or immutable.read_bytes() != raw
        or stat.S_IMODE(immutable.lstat().st_mode) != 0o600
    ):
        raise RenderShutdownError("Render no-exposure recovery receipt differs")
    _require_no_exposure_proof_artifacts(
        state_root,
        interrupted_receipt_sha256=str(
            document["interrupted_receipt_sha256"]
        ),
        trusted_phase_receipt_sha256=str(
            document["trusted_phase_receipt_sha256"]
        ),
        no_exposure_proof_sha256=str(document["no_exposure_proof_sha256"]),
        require_original_controller=False,
    )
    return document


__all__ = [
    "NestedRenderChild",
    "RenderShutdownError",
    "nested_render_child",
    "nested_render_child_active",
    "render_shutdown_requested",
    "request_render_shutdown",
    "require_render_shutdown_fence",
    "require_render_shutdown_no_exposure_recovery",
    "resolve_render_shutdown_fence",
    "resolve_render_shutdown_no_exposure_fence",
    "write_render_shutdown_receipt",
]
