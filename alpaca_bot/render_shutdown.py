"""Process-local Render cancellation and durable restart reconciliation fence."""

from __future__ import annotations

import hashlib
import json
import os
import re
import signal
import stat
import threading
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Iterator, Mapping


_STOP = threading.Event()
_CHILD_LOCK = threading.RLock()
_ACTIVE_NESTED_CHILDREN = 0
_ACTIVE_NESTED_CHILD_PID: int | None = None


class RenderShutdownError(RuntimeError):
    """Render shutdown state or its durable receipt did not verify."""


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
    return document


__all__ = [
    "NestedRenderChild",
    "RenderShutdownError",
    "nested_render_child",
    "nested_render_child_active",
    "render_shutdown_requested",
    "request_render_shutdown",
    "require_render_shutdown_fence",
    "resolve_render_shutdown_fence",
    "write_render_shutdown_receipt",
]
