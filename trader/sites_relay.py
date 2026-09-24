"""One-way status relay to the owner's ChatGPT Site dashboard.

The Site (https://alpaca-operator-dashboard.tinatsntx.chatgpt.site) shows
whatever the worker last pushed. This module keeps the wire protocol the
Site already accepts (signed "alpaca-sites-relay-v2" envelopes, a durable
sequence/acknowledgement chain, the "alpaca-dashboard-status-v1" document)
and fills it from this engine's status.json.

It is observability only: no broker, order, Git, or deploy authority. It
reads three secrets from the environment (never logged or written to disk),
talks only to the fixed endpoint, refuses redirects, and every failure stays
inside this thread.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import logging
import os
import re
import secrets
import threading
import time
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from typing import Callable
from urllib.error import HTTPError, URLError
from urllib.request import HTTPRedirectHandler, Request, build_opener

from trader.timeutil import UTC, NY, parse_ts

log = logging.getLogger(__name__)

ENDPOINT = "https://alpaca-operator-dashboard.tinatsntx.chatgpt.site/api/relay"
TOKEN_ENV = "AAB4_SITES_RELAY_TOKEN"
BYPASS_ENV = "AAB4_SITES_BYPASS_TOKEN"
SIGNING_ENV = "AAB4_SITES_SIGNING_KEY"
STATUS_SCHEMA = "alpaca-dashboard-status-v1"
ENVELOPE_SCHEMA = "alpaca-sites-relay-v2"
INTERVAL_SECONDS = 60.0
TIMEOUT_SECONDS = 12.0
MAX_STATUS_BYTES = 96 * 1024
MAX_ENVELOPE_BYTES = 560 * 1024
EXPIRY_SECONDS = 300
ZERO_SHA256 = "0" * 64
_TOKEN_RE = re.compile(r"^[A-Za-z0-9_-]{43,256}$")
_HEX64 = re.compile(r"^[0-9a-f]{64}$")

Transport = Callable[[bytes, str, str, float], tuple[int, bytes]]


class RelayError(RuntimeError):
    pass


def canonical_json(value: object) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)


def utc_text(dt: datetime) -> str:
    return dt.astimezone(UTC).isoformat(timespec="microseconds").replace("+00:00", "Z")


# ------------------------------------------------------------- status map
def _money(x) -> str:
    try:
        v = float(x)
    except (TypeError, ValueError):
        return "n/a"
    return f"{'+' if v >= 0 else '-'}${abs(v):,.2f}"


def build_site_status(status: dict, now: datetime) -> dict:
    """Map the engine's status.json onto the Site's status-v1 document."""
    updated = parse_ts(status["updated_at"]) if status.get("updated_at") else None
    fresh = updated is not None and timedelta(0) <= now - updated <= timedelta(minutes=5)
    phase = status.get("phase") or "unknown"
    acct = status.get("account") or {}
    today = status.get("today") or {}
    positions = status.get("positions") or []
    errors = status.get("recent_errors") or []
    session = status.get("session") or {}
    session_date = session.get("date") or now.astimezone(NY).date().isoformat()
    open_now = phase == "open"
    halted, paused = bool(status.get("halted")), bool(status.get("paused"))
    strategies = status.get("strategies") or {}

    if not fresh:
        lamp, reason = "RED", "ENGINE_STATUS_STALE"
        message = "The trading engine has not reported for over 5 minutes."
    elif halted:
        lamp, reason = "AMBER", "DAILY_LOSS_STOP"
        message = str(status.get("halt_reason") or "Daily loss stop reached; no new entries today.")
    elif paused:
        lamp, reason = "AMBER", "PAUSED_BY_OPERATOR"
        message = "Paused by operator (PAUSE file): no new entries; exits still managed."
    elif errors:
        lamp, reason = "AMBER", "RECENT_ERRORS"
        message = f"Running; {len(errors)} recent error(s), latest: {errors[-1]}"
    else:
        lamp, reason = "GREEN", "ENGINE_RUNNING"
        message = "Engine running normally."

    held = ", ".join(f"{p.get('side')} {p.get('qty')} {p.get('symbol')} ({p.get('strategy')})" for p in positions) or "none"
    active_weights = [f"{k} {v.get('weight')}" for k, v in strategies.items() if (v.get("weight") or 0) > 0]
    benched = [k for k, v in strategies.items() if not (v.get("weight") or 0) > 0]
    headline = (f"Paper trader v5 — {phase} — equity {_money(acct.get('equity')).lstrip('+')}, "
                f"day {_money(acct.get('day_pnl'))} — {len(positions)} position(s)")
    activity = (f"{today.get('entries', 0)} entries, {today.get('closed_trades', 0)} closed "
                f"({today.get('wins', 0)} wins), realized {_money(today.get('realized_pnl'))}; "
                f"signals {today.get('signals', 0)} ({today.get('signals_submitted', 0)} sent). Holding: {held}.")
    trade_status = ("HALTED — daily loss stop" if halted else "PAUSED" if paused
                    else "TRADING" if open_now else f"MARKET {phase.upper()}")
    observed = utc_text(updated) if updated else None
    heartbeat = {"status": "FRESH" if fresh and open_now else "INACTIVE", "active": bool(fresh and open_now),
                 "reason_code": "ENGINE_HEARTBEAT_FRESH" if fresh else "ENGINE_HEARTBEAT_STALE",
                 "heartbeat_at_utc": observed,
                 "lease_expires_at_utc": utc_text(updated + timedelta(minutes=2)) if updated else None,
                 "scheduler_heartbeat_at_utc": observed}
    learned = status.get("learned_as_of")
    return {
        "schema_version": STATUS_SCHEMA,
        "headline": headline,
        "activity": activity,
        "market_data": f"IEX minute bars for {len(status.get('universe') or [])} symbols; status {observed or 'unknown'}",
        "trade_status": trade_status,
        "last_reconciliation": f"Orders and positions synced with Alpaca paper as of {status.get('updated_at_ny', 'unknown')}",
        "last_verified_at": observed or "NOT_VERIFIED",
        "worker_active": bool(fresh),
        "worker_lease": heartbeat,
        "current_session_active": bool(fresh and open_now),
        "paper_order_authority": "HALTED" if halted else "PAUSED" if paused else "ENABLED",
        "orders_submitted": int(today.get("entries") or 0),
        "orders_evidence": {"status": "ENGINE_LEDGER", "orders_submitted": int(today.get("entries") or 0),
                            "session_date": session_date, "receipt_observed_at_utc": observed, "receipt_sha256": None},
        "today_session_receipt": {"status": "NOT_APPLICABLE_V5", "terminal_status": None, "terminal_reason": None,
                                  "observed_at_utc": None, "receipt_sha256": None},
        "live_money": "STRUCTURALLY_FORBIDDEN",
        "overall_status": lamp,
        "reason_code": reason,
        "message": message[:500],
        "session_phase": f"{phase} (session {session_date})",
        "runtime_snapshot_status": "FRESH" if fresh else "STALE",
        "runtime_snapshot_observed_at": observed,
        "runtime_process_evidence": {"active_phase": "session" if fresh and open_now else None,
                                     "watchdog_active": False},
        "nightly_scheduler": {"status": "COMPLETED" if learned else "NOT_REPORTED",
                              "reason_code": f"NIGHTLY_STUDY_AS_OF_{learned}" if learned else "NO_NIGHTLY_STUDY_YET",
                              "scheduled_for_utc": None, "started_at_utc": None, "finished_at_utc": None,
                              "evidence_scope": "ENGINE_V5_NIGHTLY_STUDY", "source": "trader_v5",
                              "work_key": learned, "night_date_chicago": learned, "window_ends_at_utc": None},
        "research_outcome": {"status": "VERIFIED_COMPLETED" if learned else "NOT_REPORTED",
                             "reason_code": "; ".join(active_weights) or "NO_ACTIVE_STRATEGY",
                             "trial_count": len(strategies) or None, "failed_trial_count": len(benched) or None,
                             "labels_finalized": None, "fixture_count": None,
                             "evidence_scope": "ENGINE_V5_STRATEGY_WEIGHTS"},
        "cloud_operator": {"status": "RETIRED", "model_run_status": "NOT_REPORTED", "model_ran": False,
                           "reason_code": "COACH_RUNS_INSIDE_NIGHTLY_STUDY"},
        "overnight_workflow": {"status": "ENGINE_V5", "reason_code": "SEE_NIGHTLY_REPORT"},
        "autonomy_progression": {"status": "NOT_APPLICABLE_V5"},
        "strategy_lab": {"status": "ENGINE_V5", "strategies": strategies},
        "findings_queue": {"scan_status": "NOT_APPLICABLE_V5", "reviewable_count": 0, "invalid_count": 0,
                           "scanned_at_utc": observed},
        "operator_view": {"engine": "trader v5", "phase": phase, "account": acct, "today": today,
                          "positions": positions, "positions_outside_bot": status.get("positions_outside_bot") or [],
                          "strategies": strategies, "recent_errors": errors[-8:], "halted": halted,
                          "paused": paused, "learned_as_of": learned},
        "relay_authority": {"approval": "NONE", "broker": "NONE", "deployment": "NONE", "git_write": "NONE",
                            "orders": "NONE"},
    }


# -------------------------------------------------------- wire protocol
def _default_transport(body: bytes, relay_token: str, bypass_token: str, timeout: float) -> tuple[int, bytes]:
    class _NoRedirects(HTTPRedirectHandler):
        def redirect_request(self, req, fp, code, msg, headers, newurl):  # noqa: ARG002
            return None

    request = Request(ENDPOINT, data=body, method="POST", headers={
        "Accept": "application/json", "Content-Type": "application/json",
        "OAI-Sites-Authorization": f"Bearer {bypass_token}", "User-Agent": "aab4-sites-relay/1",
        "X-Alpaca-Relay-Token": relay_token})
    try:
        with build_opener(_NoRedirects()).open(request, timeout=timeout) as response:
            return int(response.status), response.read(4096)
    except HTTPError as exc:
        return int(exc.code), exc.read(4096)


@dataclass
class SequenceStore:
    """Durable chain cursor, file-compatible with the retired bot's relay."""

    path: Path

    def load(self) -> dict:
        if not self.path.exists():
            return {"epoch": 1, "last_sequence": 0, "previous_ack_sha256": ZERO_SHA256, "pending_envelope_b64": None}
        doc = json.loads(self.path.read_text(encoding="utf-8"))
        if (not isinstance(doc.get("epoch"), int) or not isinstance(doc.get("last_sequence"), int)
                or not _HEX64.fullmatch(str(doc.get("previous_ack_sha256")))):
            raise RelayError("relay sequence state is invalid")
        doc.setdefault("pending_envelope_b64", None)
        return doc

    def write(self, doc: dict) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.parent / f".{self.path.name}.{secrets.token_hex(6)}.tmp"
        tmp.write_text(canonical_json(doc), encoding="utf-8")
        os.replace(tmp, self.path)


class SiteRelay:
    def __init__(self, token: str, bypass: str, signing_key: str, store: SequenceStore,
                 transport: Transport = _default_transport, timeout: float = TIMEOUT_SECONDS):
        for value in (token, bypass, signing_key):
            if not _TOKEN_RE.fullmatch(value or ""):
                raise RelayError("Site relay credential is missing or malformed")
        if len({token, bypass, signing_key}) != 3:
            raise RelayError("Site relay credentials must be distinct")
        self._token, self._bypass, self._key = token, bypass, signing_key
        self.store, self.transport, self.timeout = store, transport, timeout

    def __repr__(self) -> str:
        return "SiteRelay()"

    @staticmethod
    def from_environment(state_root: Path, environ=os.environ) -> "SiteRelay | None":
        values = [environ.get(k, "") for k in (TOKEN_ENV, BYPASS_ENV, SIGNING_ENV)]
        if not all(values):
            return None
        return SiteRelay(*values, store=SequenceStore(state_root / "autonomy" / "sites_relay_sequence_v2.json"))

    def _envelope(self, content_json: str, observed_at: str, epoch: int, sequence: int, previous_ack: str) -> bytes:
        issued = datetime.now(UTC)
        unsigned = {
            "schema_version": ENVELOPE_SCHEMA, "kind": "status", "observed_at": observed_at,
            "content_sha256": hashlib.sha256(content_json.encode("utf-8")).hexdigest(),
            "content_json": content_json, "issuer": "AAB4_RENDER_PAPER_WORKER", "runtime": "RENDER_PAPER_ONLY",
            "audience": "ALPACA_OPERATOR_DASHBOARD", "key_id": "aab4-render-v1", "epoch": epoch,
            "sequence": sequence, "nonce": secrets.token_urlsafe(24), "iat": utc_text(issued),
            "exp": utc_text(issued + timedelta(seconds=EXPIRY_SECONDS)), "previous_ack_sha256": previous_ack,
        }
        body = canonical_json(unsigned).encode("utf-8")
        signature = hmac.new(self._key.encode("utf-8"), body, hashlib.sha256).hexdigest()
        return canonical_json({**unsigned, "signature_hmac_sha256": signature}).encode("utf-8")

    def post_status(self, document: dict, observed_at: datetime) -> str:
        content_json = canonical_json(document)
        if len(content_json.encode("utf-8")) > MAX_STATUS_BYTES:
            raise RelayError("status document too large")
        observed = utc_text(observed_at)
        for _ in range(2):  # the first pass may settle a body left pending by a crash
            state = self.store.load()
            if state["pending_envelope_b64"]:
                body = base64.b64decode(state["pending_envelope_b64"])
                is_request = False
            else:
                state["last_sequence"] += 1
                body = self._envelope(content_json, observed, state["epoch"], state["last_sequence"],
                                      state["previous_ack_sha256"])
                if len(body) > MAX_ENVELOPE_BYTES:
                    raise RelayError("envelope too large")
                state["pending_envelope_b64"] = base64.b64encode(body).decode("ascii")
                self.store.write(state)  # reserve the sequence before sending
                is_request = True
            envelope_sha = hashlib.sha256(body).hexdigest()
            content_sha = json.loads(body)["content_sha256"]
            code, response = self.transport(body, self._token, self._bypass, self.timeout)
            if code == 410 and b"expired_unaccepted_envelope" in response:
                state["pending_envelope_b64"] = None
                self.store.write(state)
                continue
            if code not in (200, 201):
                raise RelayError(f"Site answered HTTP {code}")
            ack = json.loads(response.decode("utf-8"))
            if (ack.get("envelope_sha256") != envelope_sha or ack.get("content_sha256") != content_sha
                    or (code, ack.get("disposition")) not in {(201, "inserted"), (200, "duplicate")}):
                raise RelayError("Site acknowledgement did not match")
            state["previous_ack_sha256"] = hashlib.sha256(response).hexdigest()
            state["pending_envelope_b64"] = None
            self.store.write(state)
            if is_request:
                return envelope_sha
        raise RelayError("status was not acknowledged")


def start(state_dir: Path, *, interval: float = INTERVAL_SECONDS) -> threading.Thread | None:
    """Push status.json to the Site every minute from a daemon thread."""
    try:
        relay = SiteRelay.from_environment(state_dir.parent)
    except RelayError as exc:
        log.warning("Site relay disabled: %s", exc)
        return None
    if relay is None:
        log.info("Site relay not configured (no AAB4_SITES_* variables)")
        return None

    def loop() -> None:
        failures = 0
        while True:
            try:
                status = json.loads((state_dir / "status.json").read_text(encoding="utf-8"))
                now = datetime.now(UTC)
                relay.post_status(build_site_status(status, now), now)
                if failures:
                    log.info("Site relay recovered after %d failed attempt(s)", failures)
                failures = 0
            except (OSError, ValueError, RelayError, URLError) as exc:
                failures += 1
                if failures in (1, 5) or failures % 60 == 0:
                    detail = str(exc) if isinstance(exc, RelayError) else type(exc).__name__
                    log.warning("Site relay attempt failed (%d in a row): %s", failures, detail)
            except Exception as exc:  # never let the dashboard affect trading
                failures += 1
                log.warning("Site relay unexpected error: %s", type(exc).__name__)
            time.sleep(interval)

    thread = threading.Thread(target=loop, name="site-relay", daemon=True)
    thread.start()
    log.info("Site relay started (every %.0f s)", interval)
    return thread
