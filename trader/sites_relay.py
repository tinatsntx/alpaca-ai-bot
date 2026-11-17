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


_SITE_ERROR_CODE = re.compile(r"^[a-z0-9_]{1,64}$")


def _site_error_suffix(response: bytes) -> str:
    """' (code)' when the Site answered {"error": "<fixed token>"}; never echoes any other response bytes."""
    try:
        parsed = json.loads(response.decode("utf-8"))
    except (ValueError, RecursionError):  # UnicodeDecodeError is a ValueError
        return ""
    code = parsed.get("error") if isinstance(parsed, dict) else None
    return f" ({code})" if isinstance(code, str) and _SITE_ERROR_CODE.fullmatch(code) else ""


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


# The Site validates the status-v1 contract strictly: every evidence block
# below keeps the exact keys and values the retired bot sent, and
# paper_order_authority must be one of the values the Site knows. This
# engine's own state goes into the free-text fields and operator_view.
AUTHORITY_ENABLED = "ENABLED_WITHIN_FIXED_LIMITS"
AUTHORITY_STOPPED = "DISABLED"
AUTHORITY_UNHEALTHY = "DISABLED_AUTOMATION_NOT_HEALTHY"
_NO_REASON = "CURRENT_CHICAGO_NIGHT_OUTSIDE_WINDOW"
_LAB_ABSENT = "STRATEGY_LAB_ROOT_UNAVAILABLE"


def _iso(dt: datetime) -> str:
    return dt.astimezone(UTC).isoformat()


def _contract_blocks(session_date: str) -> dict:
    """Evidence blocks of the retired bot, in their honest "not reported" state."""
    return {
        "orders_submitted": None,
        "orders_evidence": {"status": "NOT_VERIFIED", "orders_submitted": None, "session_date": session_date,
                            "receipt_observed_at_utc": None, "receipt_sha256": None},
        "today_session_receipt": {"status": "NOT_VERIFIED", "terminal_status": None, "terminal_reason": None,
                                  "observed_at_utc": None, "receipt_sha256": None},
        "live_money": "STRUCTURALLY_FORBIDDEN",
        "autonomy_progression": {
            "schema_version": "autonomy-progression-v1", "verification_status": "UNVERIFIED",
            "current_stage": "UNVERIFIED", "decision": "UNVERIFIED", "decision_blockers": [],
            "criteria": {"blockers": [], "failed_count": None, "passed_count": None, "total_count": None},
            "demotion": {"active": False, "from_stage": None, "to_stage": None},
            "enrollment_state": "NOT_IMPLEMENTED", "entry_lock_active": None, "evaluated_at_utc": None,
            "evidence_age_seconds": None, "live_unlock_status": "DISABLED", "next_stage": None,
            "paper_drawdown_recovery_active": None, "policy_id": None, "previous_stage": None,
            "reason_code": "AUTONOMY_PROGRESSION_RECEIPT_INVALID", "receipt_hash_prefix": None,
            "risk_ceiling": None, "risk_multiplier": None, "rollback_target": "NO_TRADE",
            "runtime": {"broker_writes_authorized": False, "live_money": "STRUCTURALLY_FORBIDDEN",
                        "live_route_authorized": False, "order_submission_authorized": False, "paper_only": True,
                        "runtime_activation_authorized": False},
            "runtime_posture": "UNVERIFIED",
        },
        "strategy_lab": {
            "schema_version": "strategy-lab-v1", "report_only": True, "status": "UNVERIFIED",
            "rollback_target": "NO_TRADE",
            "authority": {"git_write": "NONE", "source_mutation": "NONE", "deployment": "NONE", "broker": "NONE",
                          "orders": "NONE", "live_money": "STRUCTURALLY_FORBIDDEN"},
            "evolution": {"verification_status": "UNVERIFIED", "status": "INVALID", "reason_code": _LAB_ABSENT,
                          "phase": "NOT_REPORTED", "scheduled_for_utc": None, "evidence_age_seconds": None,
                          "evidence_fresh": False, "candidate_count": None, "holdout_state": "NOT_REPORTED",
                          "receipt_hash_prefix": None},
            "governance": {"verification_status": "UNVERIFIED", "reason_code": _LAB_ABSENT,
                           "governed_artifact_count": 0, "latest_artifact": None,
                           "automatic_paper_governance": {"supported_by_governed_pipeline": False,
                                                          "runtime_enabled": None, "currently_eligible": False,
                                                          "reason_code": _LAB_ABSENT}},
        },
        "findings_queue": {"scan_status": "UNVERIFIED", "reviewable_count": None, "invalid_count": None,
                           "scanned_at_utc": None},
        "relay_authority": {"approval": "NONE", "broker": "NONE", "deployment": "NONE", "git_write": "NONE",
                            "orders": "NONE"},
    }


def _parse(value) -> datetime | None:
    if not isinstance(value, str):
        return None
    try:
        return parse_ts(value)
    except (TypeError, ValueError, AttributeError):
        return None


def _nightly_lanes(nightly: dict | None) -> dict:
    """The Site's overnight lanes, filled from this engine's nightly study.

    Probed against the Site on 2026-09-25: research_outcome and
    overnight_workflow accept a completed study in the retired bot's
    vocabulary; nightly_scheduler only accepts a job in the old 19:00 Chicago
    window (this engine studies right after the close, so it stays "not
    reported" with a reason); cloud_operator only accepts the placeholder
    (the Site fills that lane from its own operator channel). The coach run
    is shown in operator_view instead.
    """
    scheduler = {"status": "NOT_REPORTED", "reason_code": "NO_NIGHTLY_STUDY_YET", "scheduled_for_utc": None,
                 "started_at_utc": None, "finished_at_utc": None, "evidence_scope": "SCHEDULER_LIFECYCLE_ONLY",
                 "source": "SCHEDULER_SNAPSHOT", "work_key": None, "night_date_chicago": None,
                 "window_ends_at_utc": None}
    research = {"status": "NOT_REPORTED", "reason_code": "NO_NIGHTLY_RESEARCH_OUTCOME_REPORTED",
                "trial_count": None, "failed_trial_count": None, "labels_finalized": None, "fixture_count": None,
                "evidence_scope": "INNER_SCHEDULER_RESULT_REQUIRED"}
    operator = {"status": "AWAITING_OPERATOR_RECEIPT", "model_run_status": "NOT_REPORTED", "model_ran": False,
                "reason_code": "NO_OPERATOR_RECEIPT_IN_WORKER_STATUS"}
    workflow = {"status": "NOT_REPORTED", "workflow_completed": False, "reason_code": "NO_NIGHTLY_STUDY_YET",
                "error_type": None, "scheduled_for_utc": None, "started_at_utc": None, "finished_at_utc": None,
                "work_key": None, "night_date_chicago": None, "window_ends_at_utc": None}
    if nightly and nightly.get("as_of"):
        night = str(nightly["as_of"])[:10]
        finished_dt = _parse(nightly.get("generated_at"))
        seconds = nightly.get("seconds")
        finished = utc_text(finished_dt) if finished_dt else None
        started = (utc_text(finished_dt - timedelta(seconds=float(seconds)))
                   if finished_dt and isinstance(seconds, (int, float)) and not isinstance(seconds, bool) else None)
        variants = nightly.get("variants")
        scheduler["reason_code"] = "ENGINE_V5_STUDIES_AFTER_THE_CLOSE_SEE_RESEARCH_OUTCOME"
        research.update(status="VERIFIED_COMPLETED", reason_code="NIGHTLY_WORK_COMPLETED",
                        trial_count=variants if isinstance(variants, int) and not isinstance(variants, bool) else None,
                        evidence_scope="TRUSTED_WORKFLOW_RECEIPT_NO_LABEL_BREAKDOWN")
        workflow.update(status="COMPLETED", workflow_completed=True, reason_code="NIGHTLY_STUDY_COMPLETED",
                        scheduled_for_utc=started, started_at_utc=started, finished_at_utc=finished,
                        work_key=f"nightly:{night}", night_date_chicago=night)
    return {"nightly_scheduler": scheduler, "research_outcome": research, "cloud_operator": operator,
            "overnight_workflow": workflow}


# The Site rejects a whole status post if any text looks like a credential, an
# identifier, a URL or a file path (its lib/sensitive-content.ts). AI-written
# notes are free text, so anything near those patterns is withheld rather than
# risking a blank dashboard.
_RISKY_WORDS = re.compile(
    r"token|auth|bearer|secret|passw|credential|api.?key|private.?key|signing.?key|access.?key|"
    r"account.?(?:id|number|uuid)|order.?id|client.?order|broker.?id|https?|www\.|file\.?:|\bsk-",
    re.IGNORECASE)
_UNSAFE_CHARS = re.compile(r"[^\w\s.,;()%+'!?–—-]")


def site_safe_text(value: object, limit: int = 600) -> str | None:
    """``value`` as one plain line the Site accepts, or None if it must be withheld."""
    text = " ".join(str(value or "").split())
    if not text:
        return ""
    if _RISKY_WORDS.search(text):
        return None
    text = _UNSAFE_CHARS.sub(" ", text.replace(":", " -"))
    text = " ".join(text.split())
    if len(text) > limit:
        text = text[:limit].rsplit(" ", 1)[0] + " ..."
    return text


def _nightly_for_site(nightly: dict | None) -> dict | None:
    """The nightly study for the Site's operator view, with the AI's free text made safe."""
    if not nightly:
        return None
    out = {k: v for k, v in nightly.items() if k != "coach"}
    coach = nightly.get("coach")
    if isinstance(coach, dict):
        notes = site_safe_text(coach.get("notes"))
        out["coach"] = {
            "status": coach.get("status"), "proposals": coach.get("proposals"), "adopted": coach.get("adopted"),
            "notes": notes or "", "notes_withheld": notes is None,
            "outcomes": [{"strategy": site_safe_text(o.get("strategy"), 40) or "",
                          "result": site_safe_text(o.get("result"), 200) or "withheld"}
                         for o in (coach.get("outcomes") or [])[:4] if isinstance(o, dict)],
        }
    return out


def _coach_text(nightly: dict | None) -> str:
    """One plain line about the AI coach (the Site's own AI panel only accepts
    receipts from the retired cloud operator, so the coach is reported here)."""
    coach = (nightly or {}).get("coach")
    if not isinstance(coach, dict):
        return ""
    status = str(coach.get("status") or "not run")
    if not status.startswith("ok"):
        return f"; AI coach {status[:80]}"
    model = status[4:].split(",")[0] if status.startswith("ok (") else "ran"
    text = (f"; AI coach ({model}) proposed {coach.get('proposals') or 0} setting(s), "
            f"{coach.get('adopted') or 0} started a paper trial")
    found = (nightly or {}).get("ai_settings")
    if isinstance(found, dict) and (found.get("trial") or found.get("proven")):
        text += f"; AI-found settings: {found.get('trial') or 0} on trial, {found.get('proven') or 0} kept"
    return text


def _position_text(p: dict) -> str:
    qty = p.get("qty")
    size = f"{qty:g} " if isinstance(qty, (int, float)) else ""
    return f"{p.get('side')} {size}{p.get('symbol')} ({p.get('strategy')}, {p.get('status')})"


def build_site_status(status: dict, now: datetime) -> dict:
    """Map the engine's status.json onto the Site's status-v1 document."""
    updated = parse_ts(status["updated_at"]) if status.get("updated_at") else None
    age = None if updated is None else now - updated
    fresh = age is not None and timedelta(0) <= age <= timedelta(minutes=5)
    phase = str(status.get("phase") or "unknown")
    acct = status.get("account") or {}
    today = status.get("today") or {}
    positions = status.get("positions") or []
    errors = status.get("recent_errors") or []
    session = status.get("session") or {}
    session_date = session.get("date") or now.astimezone(NY).date().isoformat()
    halted, paused = bool(status.get("halted")), bool(status.get("paused"))
    strategies = status.get("strategies") or {}
    learned = status.get("learned_as_of")
    nightly = status.get("nightly") if isinstance(status.get("nightly"), dict) else None
    # The session "lease" is the engine's own heartbeat while the market is open.
    leased = bool(fresh and phase == "open" and age is not None and age < timedelta(minutes=3))

    if not fresh:
        lamp, reason, headline, authority = "RED", "ENGINE_STATUS_STALE", "ENGINE NOT REPORTING", AUTHORITY_UNHEALTHY
        message = "The paper trading engine has not reported for over 5 minutes."
    elif halted:
        lamp, reason, headline, authority = "AMBER", "DAILY_LOSS_STOP", "HALTED — DAILY LOSS STOP", AUTHORITY_STOPPED
        message = str(status.get("halt_reason") or "Daily loss stop reached; no new entries today.")
    elif paused:
        lamp, reason, headline, authority = "AMBER", "PAUSED_BY_OPERATOR", "PAUSED BY OPERATOR", AUTHORITY_STOPPED
        message = "PAUSE file present: no new entries; open positions are still managed."
    elif errors:
        lamp, reason, authority = "AMBER", "RECENT_ENGINE_ERRORS", AUTHORITY_ENABLED
        headline = "TRADING — RECENT ERRORS" if phase == "open" else "READY — RECENT ERRORS"
        # Exception text may contain paths, provider identifiers, or credentials.
        # Keep details in the worker logs, never in the outbound Site document.
        message = f"{len(errors)} recent error(s); details are available in the worker logs."
    else:
        lamp, reason, authority = "GREEN", "PAPER_ENGINE_RUNNING", AUTHORITY_ENABLED
        headline = "TRADING" if phase == "open" else "READY — MARKET CLOSED"
        message = "Paper trading engine v5 is running normally."
    message = f"{message} Equity {_money(acct.get('equity')).lstrip('+')}, day {_money(acct.get('day_pnl'))}."

    activity = (f"Today {session_date}: {today.get('entries', 0)} entries, {today.get('closed_trades', 0)} closed "
                f"({today.get('wins', 0)} wins), realized {_money(today.get('realized_pnl'))}; "
                f"{today.get('signals', 0)} signals, {today.get('signals_submitted', 0)} sent.")
    held = "; ".join(_position_text(p) for p in positions)
    weights = ", ".join(f"{k} {v.get('weight')}" for k, v in strategies.items()) or "none yet"
    observed = _iso(updated) if updated else None
    document = {
        "schema_version": STATUS_SCHEMA,
        "headline": headline,
        "activity": activity[:500],
        "market_data": (f"IEX minute bars, {len(status.get('universe') or [])} symbols; "
                        f"engine update {status.get('updated_at_ny') or 'unknown'}"),
        "trade_status": (f"Holding {len(positions)}: {held}" if positions else "No open positions")[:500],
        "last_reconciliation": (f"Synced with Alpaca paper {status.get('updated_at_ny')}" if fresh
                                else "NOT VERIFIED FOR CURRENT SESSION"),
        "last_verified_at": observed or "NOT_VERIFIED",
        "worker_active": leased,
        "worker_lease": {
            "status": "FRESH" if leased else "INACTIVE", "active": leased,
            "reason_code": ("SESSION_WORKER_LEASE_AND_SCHEDULER_HEARTBEAT_VERIFIED" if leased
                            else "NO_ACTIVE_SESSION_WORKER_LEASE"),
            "heartbeat_at_utc": utc_text(updated) if leased and updated else None,
            "lease_expires_at_utc": utc_text(updated + timedelta(minutes=3)) if leased and updated else None,
            "scheduler_heartbeat_at_utc": utc_text(updated) if updated else None,
        },
        "current_session_active": leased,
        "paper_order_authority": authority,
        "overall_status": lamp,
        "reason_code": reason,
        "message": message[:500],
        "session_phase": (f"SESSION ACTIVE — trader v5, session {session_date}" if leased
                          else f"{phase.upper()} — nightly study {learned or 'not run yet'}: {weights}"
                          f"{_coach_text(nightly)}")[:500],
        "runtime_snapshot_status": "LIVE_LOCAL_SNAPSHOT" if fresh else "DEGRADED_LAST_COMPLETE_SNAPSHOT",
        "runtime_snapshot_observed_at": observed,
        "runtime_process_evidence": {"active_phase": "session" if leased else None, "watchdog_active": False},
        "operator_view": {
            "engine": "trader v5 (paper only)", "phase": phase, "session_date": session_date,
            "account": acct, "today": today,
            "positions": [{k: p.get(k) for k in ("symbol", "side", "qty", "status", "strategy", "style", "entry",
                                                 "stop", "target", "last")} for p in positions[:20]],
            "positions_outside_bot": (status.get("positions_outside_bot") or [])[:20],
            "strategies": {k: {"weight": v.get("weight"), "note": v.get("note")} for k, v in strategies.items()},
            "learned_as_of": learned, "nightly": _nightly_for_site(nightly), "halted": halted, "paused": paused,
            "recent_errors": ["Engine error details withheld; see worker logs." for _ in errors[-8:]],
        },
    }
    # The Site requires the New York calendar date of this post, which on
    # weekends and holidays is not the engine's last session date.
    document.update(_contract_blocks(now.astimezone(NY).date().isoformat()))
    document.update(_nightly_lanes(nightly))
    if nightly and nightly.get("as_of"):
        # The Site's scheduler chip reads nightly_scheduler first and only falls back to
        # overnight_workflow when it is absent; that lane cannot describe this engine's
        # after-close study, so leave it out once a study has completed.
        document.pop("nightly_scheduler")
    return document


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
            if code == 400 and any(reason in response for reason in
                                   (b"invalid_content_contract", b"unsafe_content")):
                # Rejected content can never be accepted: drop it (its sequence stays
                # used) so the next attempt carries fresh content instead of waiting
                # for the old body to expire.
                state["pending_envelope_b64"] = None
                self.store.write(state)
                if is_request:
                    raise RelayError(f"Site rejected the status content{_site_error_suffix(response)}")
                continue
            if code not in (200, 201):
                raise RelayError(f"Site answered HTTP {code}{_site_error_suffix(response)}")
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


RELAY_ALERT_AFTER = 30  # failed posts (about 30 minutes)
RELAY_ALERT_REPEAT = 1440  # then about once a day while it stays down


def start(state_dir: Path, *, interval: float = INTERVAL_SECONDS, alerter=None) -> threading.Thread | None:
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
                if failures >= RELAY_ALERT_AFTER and alerter is not None:
                    alerter.notify("relay_ok", "Dashboard updates are working again.")
                failures = 0
            except (OSError, ValueError, RelayError, URLError) as exc:
                failures += 1
                detail = str(exc) if isinstance(exc, RelayError) else type(exc).__name__
                if failures in (1, 5) or failures % 60 == 0:
                    log.warning("Site relay attempt failed (%d in a row): %s", failures, detail)
                _alert_down(alerter, failures, interval, detail)
            except Exception as exc:  # never let the dashboard affect trading
                failures += 1
                log.warning("Site relay unexpected error: %s", type(exc).__name__)
                _alert_down(alerter, failures, interval, type(exc).__name__)
            time.sleep(interval)

    thread = threading.Thread(target=loop, name="site-relay", daemon=True)
    thread.start()
    log.info("Site relay started (every %.0f s)", interval)
    return thread


def outage_text(seconds: float) -> str:
    minutes = round(seconds / 60)
    return f"about {minutes} minutes" if minutes < 120 else f"about {round(seconds / 3600)} hours"


def _alert_down(alerter, failures: int, interval: float, detail: str) -> None:
    """Phone alert at 30 failures in a row, then every further 1440. ``detail`` is the same safe text the log
    line uses (fixed strings, an HTTP status and a validated Site error token, or an exception class name)."""
    if alerter is None or failures < RELAY_ALERT_AFTER or (failures - RELAY_ALERT_AFTER) % RELAY_ALERT_REPEAT:
        return
    try:
        alerter.notify("relay_down", f"Dashboard updates have failed for {outage_text(failures * interval)} "
                                     f"({detail}).")
    except Exception:  # notify never raises; belt and braces for the relay thread
        pass
