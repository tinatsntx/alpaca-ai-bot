"""Supervised, loopback-only dashboard for the Render paper worker.

Render background workers do not have an inbound HTTP endpoint.  The worker
therefore owns the dashboard server on its loopback interface; an operator can
view it through the existing Render SSH tunnel.  This module deliberately
keeps that server in a separate thread so a dashboard failure cannot stop a
paper session or change its execution authority.

The dashboard receives a last-known-good local state projection and a draft
queue reader.  All remote mutation controls are disabled.  In particular,
this module never invokes an approval applier, creates a broker client, or
touches source control.  Any owner approval/application flow remains outside
the Render runtime.
"""

from __future__ import annotations

import inspect
import threading
from dataclasses import dataclass, field
from http.server import ThreadingHTTPServer
from pathlib import Path
from typing import Any, Callable

from .dashboard import DashboardState, build_server
from .draft_approvals import (
    DraftValidationError,
    list_queue,
    resolve_draft,
)
from .live_dashboard import build_live_state
from .render_host_contract import RENDER_STATE_ROOT


RENDER_DASHBOARD_HOST = "127.0.0.1"
RENDER_DASHBOARD_PORT = 8765
RENDER_DASHBOARD_TRANSPORT = "SSH_TUNNEL_ONLY"

DashboardEventSink = Callable[..., object]
ServerBuilder = Callable[..., tuple[ThreadingHTTPServer, str, str]]


@dataclass(frozen=True, slots=True)
class _ReadOnlyDraftView:
    """Expose queue/history reads without possessing an application method."""

    state_root: Path

    def queue(self) -> list[object]:
        return list(list_queue(self.state_root))

    def list_jobs(self) -> tuple[()]:
        # Render never applies a draft. Application jobs belong to the local
        # operator companion and are intentionally not mirrored into runtime.
        return ()

    def get(self, _job_id: str) -> None:
        return None


def _default_event_sink(event: str, **fields: object) -> None:
    """Emit only fixed, sanitized dashboard lifecycle fields."""

    # Importing the worker emitter here would create a circular import.  Keep
    # the fallback intentionally small; the worker normally supplies its own
    # redacting emitter when it starts this supervisor.
    import json

    payload = {
        "event": event,
        **fields,
        "child_output": "REDACTED",
    }
    print(json.dumps(payload, sort_keys=True, separators=(",", ":")), flush=True)


def _safe_event(
    sink: DashboardEventSink,
    event: str,
    **fields: object,
) -> None:
    """Do not let an event sink failure affect worker or dashboard state."""

    try:
        sink(event, **fields)
    except Exception:
        # Lifecycle telemetry is best effort.  It must never become a trading
        # runtime dependency or turn a dashboard fault into a worker fault.
        return


def _builder_optional_parameters(builder: ServerBuilder) -> set[str]:
    """Return named optional controls supported by the dashboard builder.

    The core dashboard is intentionally developed independently of the Render
    adapter.  This small compatibility shim lets the worker pass the explicit
    false values when the newer builder is installed, while remaining
    compatible with the older read-only signature during an image rollout.
    """

    try:
        parameters = inspect.signature(builder).parameters
    except (TypeError, ValueError):
        return set()
    supported = set(parameters)
    if any(
        parameter.kind is inspect.Parameter.VAR_KEYWORD
        for parameter in parameters.values()
    ):
        supported.update(
            {
                "allow_draft_application",
                "allow_kill_switch",
                "draft_exporter",
                "draft_loader",
                "draft_queue_loader",
            }
        )
    return supported


def _draft_exporter(state_root: Path) -> Callable[[str], bytes | None]:
    """Build a bounded GET-only exporter for a content-addressed draft."""

    def export(selector: str) -> bytes | None:
        try:
            draft = resolve_draft(state_root, selector)
            return draft.path.read_bytes()
        except (DraftValidationError, OSError):
            # The dashboard route validates the selector and response hash;
            # do not disclose draft paths or validation details on failure.
            return None

    return export


def _build_read_only_server(
    state: DashboardState,
    *,
    state_root: Path,
    builder: ServerBuilder | None = None,
) -> tuple[ThreadingHTTPServer, str, str]:
    """Build the full dashboard with Render's mutation capabilities off."""

    # The queue reader is safe for GET requests.  Passing it to the existing
    # dashboard restores the Brain/Approvals pages and approval-job history,
    # while the explicit capability flags keep every POST route disabled.
    selected_builder = build_server if builder is None else builder
    approvals = _ReadOnlyDraftView(state_root)
    kwargs: dict[str, Any] = {
        "host": RENDER_DASHBOARD_HOST,
        "port": RENDER_DASHBOARD_PORT,
        "allow_controls": False,
        "approvals": approvals,
    }
    supported = _builder_optional_parameters(selected_builder)
    # These names are optional because the core dashboard can be deployed
    # independently.  When present, each is explicitly false; this is not a
    # generic capability switch.
    for name in ("allow_draft_application", "allow_kill_switch"):
        if name in supported:
            kwargs[name] = False
    # A future builder may offer a safe handoff/export callback.  Render does
    # not supply one here: no POST action in the worker may mutate state.
    if "on_draft_export" in supported:
        kwargs["on_draft_export"] = None
    if "draft_exporter" in supported:
        kwargs["draft_exporter"] = _draft_exporter(state_root)
    elif "draft_loader" in supported:
        # ``draft_loader`` is the compatibility spelling used by one prior
        # dashboard adapter; it remains a read-only content-addressed GET.
        kwargs["draft_loader"] = _draft_exporter(state_root)
    if "draft_queue_loader" in supported:
        kwargs["draft_queue_loader"] = approvals.queue
    return selected_builder(state, **kwargs)


@dataclass(slots=True)
class RenderDashboardSupervisor:
    """Own one in-process dashboard thread and its fixed loopback server."""

    state_root: Path = RENDER_STATE_ROOT
    event_sink: DashboardEventSink = _default_event_sink
    server_builder: ServerBuilder | None = None

    _server: ThreadingHTTPServer | None = field(default=None, init=False, repr=False)
    _thread: threading.Thread | None = field(default=None, init=False, repr=False)
    _lock: threading.RLock = field(
        default_factory=threading.RLock,
        init=False,
        repr=False,
    )
    _stop_requested: bool = field(default=False, init=False, repr=False)
    _stopped_emitted: bool = field(default=False, init=False, repr=False)
    _status: str = field(default="NOT_STARTED", init=False, repr=False)

    @property
    def status(self) -> str:
        """Return a sanitized lifecycle status."""

        with self._lock:
            return self._status

    @property
    def server(self) -> ThreadingHTTPServer | None:
        """Expose the server for local health/tests, never its auth tokens."""

        with self._lock:
            return self._server

    @property
    def thread(self) -> threading.Thread | None:
        with self._lock:
            return self._thread

    def _mark_degraded(self, reason_code: str, exc: BaseException) -> None:
        with self._lock:
            if self._stop_requested:
                return
            self._status = "DEGRADED"
        _safe_event(
            self.event_sink,
            "AAB4_RENDER_DASHBOARD_DEGRADED",
            status="DEGRADED_DASHBOARD_ONLY",
            reason_code=reason_code,
            error_type=type(exc).__name__,
            trading_session_affected=False,
            paper_only=True,
            live_money_authority="STRUCTURALLY_FORBIDDEN",
        )

    def _serve(self, server: ThreadingHTTPServer) -> None:
        try:
            server.serve_forever(poll_interval=0.25)
        except Exception as exc:
            self._mark_degraded("SERVE_FAILED", exc)
        finally:
            try:
                server.server_close()
            except Exception as exc:
                self._mark_degraded("CLOSE_FAILED", exc)

    def start(self) -> bool:
        """Start the dashboard after the caller has proved bootstrap.

        ``False`` means only the optional dashboard failed.  The caller must
        continue supervising the trading worker in that case.
        """

        with self._lock:
            if self._status == "SERVING":
                return True
            if self._status == "DEGRADED":
                return False
            if self._status == "STOPPED":
                return False
            self._stop_requested = False

        server: ThreadingHTTPServer | None = None
        try:
            state = build_live_state(self.state_root)
            server, _auth_token, _csrf_token = _build_read_only_server(
                state,
                state_root=self.state_root,
                builder=self.server_builder,
            )
            # ``build_server`` already validates this, but retain an adapter
            # boundary in case a future builder is accidentally substituted.
            if (
                server.server_address[0] != RENDER_DASHBOARD_HOST
                or int(server.server_address[1]) != RENDER_DASHBOARD_PORT
            ):
                try:
                    server.server_close()
                finally:
                    raise RuntimeError("fixed loopback dashboard binding differs")
            # A stuck local request must not hold Render's worker process open
            # during shutdown.  Request handlers remain read-only and are
            # bounded by the existing dashboard loader contract.
            server.daemon_threads = True
            thread = threading.Thread(
                target=self._serve,
                args=(server,),
                name="aab4-render-dashboard",
                daemon=False,
            )
            with self._lock:
                self._server = server
                self._thread = thread
                self._status = "SERVING"
            thread.start()
        except Exception as exc:
            if server is not None:
                try:
                    server.server_close()
                except Exception:
                    pass
            with self._lock:
                self._server = None
                self._thread = None
                self._status = "DEGRADED"
            _safe_event(
                self.event_sink,
                "AAB4_RENDER_DASHBOARD_DEGRADED",
                status="DEGRADED_DASHBOARD_ONLY",
                reason_code="START_FAILED",
                error_type=type(exc).__name__,
                trading_session_affected=False,
                paper_only=True,
                live_money_authority="STRUCTURALLY_FORBIDDEN",
            )
            return False

        _safe_event(
            self.event_sink,
            "AAB4_RENDER_DASHBOARD_READY",
            status="SERVING_LOOPBACK_ONLY",
            host=RENDER_DASHBOARD_HOST,
            port=RENDER_DASHBOARD_PORT,
            transport=RENDER_DASHBOARD_TRANSPORT,
            read_only=True,
            controls_enabled=False,
            order_entry=False,
            broker_clients=0,
            runtime_git_authority="NONE",
            paper_only=True,
            live_money_authority="STRUCTURALLY_FORBIDDEN",
        )
        return True

    def stop(self, *, timeout: float = 10.0) -> bool:
        """Stop the dashboard without changing the worker's stop state."""

        with self._lock:
            if self._status == "NOT_STARTED":
                self._status = "STOPPED"
                return True
            self._stop_requested = True
            server = self._server
            thread = self._thread
            already_stopped = self._stopped_emitted

        if server is not None:
            try:
                server.shutdown()
            except Exception as exc:
                # A failed dashboard shutdown is still dashboard-only.  Do not
                # raise into Render's scheduler cleanup path.
                _safe_event(
                    self.event_sink,
                    "AAB4_RENDER_DASHBOARD_DEGRADED",
                    status="DEGRADED_DASHBOARD_ONLY",
                    reason_code="STOP_FAILED",
                    error_type=type(exc).__name__,
                    trading_session_affected=False,
                    paper_only=True,
                    live_money_authority="STRUCTURALLY_FORBIDDEN",
                )
        if thread is not None and thread is not threading.current_thread():
            thread.join(max(0.0, timeout))
        if server is not None:
            try:
                server.server_close()
            except Exception:
                pass
        with self._lock:
            self._status = "STOPPED"
            self._server = None
            self._thread = None
            should_emit = not already_stopped
            self._stopped_emitted = True
        if should_emit:
            _safe_event(
                self.event_sink,
                "AAB4_RENDER_DASHBOARD_STOPPED",
                status="STOPPED_SAFELY",
                loopback_only=True,
                paper_only=True,
                live_money_authority="STRUCTURALLY_FORBIDDEN",
            )
        return thread is None or not thread.is_alive()


def start_render_dashboard(
    state_root: Path = RENDER_STATE_ROOT,
    *,
    event_sink: DashboardEventSink = _default_event_sink,
) -> RenderDashboardSupervisor:
    """Construct and start the supervised dashboard.

    The returned supervisor is always available, including when ``start``
    reports a degraded dashboard.  This keeps worker cleanup deterministic.
    """

    supervisor = RenderDashboardSupervisor(state_root=state_root, event_sink=event_sink)
    supervisor.start()
    return supervisor


__all__ = [
    "RENDER_DASHBOARD_HOST",
    "RENDER_DASHBOARD_PORT",
    "RENDER_DASHBOARD_TRANSPORT",
    "RenderDashboardSupervisor",
    "start_render_dashboard",
]
