"""Phone alerts via a Slack incoming webhook, and an outside heartbeat.

Alerts are observability only: they never place orders or change settings,
and a failure to deliver one never blocks or ends the trading loop. Every
message is fixed wording written in this module or the engine; text from the
ledger (which can contain exception text) only ever contributes a validated
stock symbol. The webhook and heartbeat URLs are secrets: they are never
logged, printed, or put in a repr.
"""

from __future__ import annotations

import json
import logging
import queue
import re
import threading
import time
from datetime import date, datetime
from pathlib import Path
from typing import Any, Callable, Iterable, Mapping
from urllib.error import HTTPError
from urllib.request import HTTPRedirectHandler, Request, build_opener

from trader.timeutil import NY, UTC, parse_ts

log = logging.getLogger(__name__)

TIMEOUT_SECONDS = 8.0
RETRY_DELAY_SECONDS = 20.0
QUEUE_SIZE = 50
DAILY_CAP = 40
MAX_CHARS = 600
PREFIX = "Paper bot: "
USER_AGENT = "paper-bot-alerts/1"
LIMIT_TEXT = "Alert limit reached for today; further alerts are in the worker logs."
HEARTBEAT_MAX_AGE_SECONDS = 180.0
BUSY_MAX_AHEAD_SECONDS = 3600.0  # sanity bound: busy_until at most 60 minutes after updated_at
WARN_EVERY_SECONDS = 3600.0

_SYMBOL = re.compile(r"[A-Z][A-Z.]{0,6}")
_HEX7 = re.compile(r"[0-9a-f]{7}")

# Ledger event kinds that reach the phone, each with a FIXED sentence.
_LEDGER_SENTENCES: dict[str, str] = {
    "protection_failed": ("Could not place the protective stop for {sym} after repeated tries; "
                          "the bot is closing that position."),
    "exit_failed": "The exit for {sym} failed repeatedly; the position may still be open. Check the Alpaca paper account.",
    "qty_mismatch": "The share count for {sym} at the broker does not match the bot's ledger.",
    "exit_retry": "Retrying a stuck exit for {sym} at the new session.",
    "halted": "Daily loss stop reached; no new entries today. Open positions are still managed.",
}
# A failed nightly study is reported by the daily summary after the final attempt, not per attempt.
_NO_SYMBOL = "a position"

PostTransport = Callable[[str, bytes, float], int]
GetTransport = Callable[[str, float], int]


class _NoRedirects(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):  # noqa: ARG002
        return None


def _open(request: Request, timeout: float) -> int:
    try:
        with build_opener(_NoRedirects()).open(request, timeout=timeout) as response:
            return int(response.status)
    except HTTPError as exc:  # includes a refused redirect (3xx)
        code = int(exc.code)
        exc.close()
        return code


def _post(url: str, body: bytes, timeout: float) -> int:
    return _open(Request(url, data=body, method="POST", headers={
        "Content-Type": "application/json", "User-Agent": USER_AGENT}), timeout)


def _get(url: str, timeout: float) -> int:
    return _open(Request(url, method="GET", headers={"User-Agent": USER_AGENT}), timeout)


def _slack_escape(text: str) -> str:
    # Slack reads &, < and > as markup (links, @channel); send them literally.
    return text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def build_text(text: str) -> str:
    return (PREFIX + str(text))[:MAX_CHARS]


def ledger_alert(kind: str, message: str) -> tuple[str, str] | None:
    """(sentence, key) for an allow-listed ledger event kind, or None. Only a validated symbol is taken from
    ``message``; nothing else in it can reach the phone."""
    sentence = _LEDGER_SENTENCES.get(kind)
    if sentence is None:
        return None
    if "{sym}" not in sentence:
        return sentence, ""
    head, sep, _ = str(message).partition(":")
    symbol = head if sep and _SYMBOL.fullmatch(head) else ""
    return sentence.format(sym=symbol or _NO_SYMBOL), symbol


def build_tag(environ: Mapping[str, str]) -> str:
    """' (build abc1234)' from RENDER_GIT_COMMIT when it is a commit hash, else ''."""
    short = str(environ.get("RENDER_GIT_COMMIT") or "")[:7].lower()
    return f" (build {short})" if _HEX7.fullmatch(short) else ""


class NullAlerter:
    """Alerts switched off: same methods, does nothing."""

    def notify(self, kind: str, text: str, *, key: str = "", min_interval_seconds: float = 1800) -> bool:  # noqa: ARG002
        return False

    def flush(self, timeout: float) -> None:  # noqa: ARG002
        return None

    def on_ledger_event(self, level: str, kind: str, message: str) -> None:  # noqa: ARG002
        return None

    def __repr__(self) -> str:
        return "NullAlerter()"


class Alerter:
    """Sends short fixed-wording messages to a Slack webhook from one daemon thread."""

    def __init__(self, webhook_url: str, *, transport: PostTransport | None = None,
                 clock: Callable[[], datetime] | None = None):
        self._url = webhook_url
        self._transport = transport or _post
        self._clock = clock or (lambda: datetime.now(UTC))
        self._queue: queue.Queue[str] = queue.Queue(maxsize=QUEUE_SIZE)
        self._lock = threading.Lock()
        self._thread: threading.Thread | None = None
        self._last_sent: dict[tuple[str, str], datetime] = {}
        self._day: date | None = None
        self._day_count = 0
        self._cap_noted = False
        self._last_drop_warning: float | None = None
        self.dropped = 0
        self.retry_delay = RETRY_DELAY_SECONDS

    def __repr__(self) -> str:
        return "Alerter()"

    @staticmethod
    def from_settings(settings) -> "Alerter | NullAlerter":
        url = getattr(settings, "slack_webhook_url", None)
        return Alerter(url) if url else NullAlerter()

    # --------------------------------------------------------------- notify
    def notify(self, kind: str, text: str, *, key: str = "", min_interval_seconds: float = 1800) -> bool:
        """Queue one message; never blocks or raises. True when it was queued."""
        try:
            return self._notify(kind, text, key, min_interval_seconds)
        except Exception as exc:  # an alert must never affect trading
            log.warning("alert skipped (%s)", type(exc).__name__)
            return False

    def _notify(self, kind: str, text: str, key: str, min_interval: float) -> bool:
        now = self._clock()
        with self._lock:
            last = self._last_sent.get((kind, key))
            if last is not None and (now - last).total_seconds() < min_interval:
                return False
            today = now.astimezone(NY).date()
            if today != self._day:
                self._day, self._day_count, self._cap_noted = today, 0, False
            if self._day_count >= DAILY_CAP:
                if self._cap_noted:
                    return False
                self._cap_noted = True
                self._enqueue(LIMIT_TEXT)
                log.warning("alert limit reached for today; further alerts only in this log")
                return False
            if not self._enqueue(text):
                return False
            self._last_sent[(kind, key)] = now
            self._day_count += 1
            return True

    def _enqueue(self, text: str) -> bool:
        if self._thread is None:
            self._thread = threading.Thread(target=self._run, name="alerts", daemon=True)
            self._thread.start()
        try:
            self._queue.put_nowait(build_text(text))
            return True
        except queue.Full:
            self.dropped += 1
            stamp = time.monotonic()
            if self._last_drop_warning is None or stamp - self._last_drop_warning >= WARN_EVERY_SECONDS:
                self._last_drop_warning = stamp
                log.warning("alert queue full; %d alert(s) dropped so far", self.dropped)
            return False

    def flush(self, timeout: float) -> None:
        """Wait up to ``timeout`` seconds for queued alerts to be sent (or given up on)."""
        deadline = time.monotonic() + max(timeout, 0.0)
        with self._queue.all_tasks_done:
            while self._queue.unfinished_tasks:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return
                self._queue.all_tasks_done.wait(remaining)

    # ------------------------------------------------------------- delivery
    def _run(self) -> None:
        while True:
            text = self._queue.get()
            try:
                self._deliver(text)
            except Exception as exc:
                log.warning("alert not delivered (%s)", type(exc).__name__)
            finally:
                self._queue.task_done()

    def _deliver(self, text: str) -> None:
        body = json.dumps({"text": _slack_escape(text)}).encode("utf-8")
        for attempt in (1, 2):
            try:
                code = self._transport(self._url, body, TIMEOUT_SECONDS)
            except Exception as exc:  # network error; never log its text (it may carry the URL)
                problem, retry = f"network error: {type(exc).__name__}", True
            else:
                if 200 <= code < 300:
                    return
                problem, retry = f"HTTP {code}", code == 429 or code >= 500
            if attempt == 1 and retry:
                time.sleep(self.retry_delay)
                continue
            log.warning("alert not delivered (%s)", problem)
            return

    # --------------------------------------------------------- ledger hook
    def on_ledger_event(self, level: str, kind: str, message: str) -> None:  # noqa: ARG002
        found = ledger_alert(kind, message)
        if found is not None:
            sentence, key = found
            self.notify(kind, sentence, key=key)


# ------------------------------------------------------------ daily summary
def _money(value: float, sign: bool = False) -> str:
    text = f"${abs(value):,.2f}"
    if value < 0:
        return "-" + text
    return ("+" + text) if sign else text


def _plural(n: int, one: str, many: str) -> str:
    return f"{n} {one if n == 1 else many}"


def daily_summary_text(day: date, *, entries: Iterable[Any], exits: Iterable[Any], holding: Iterable[Any],
                       daily: dict | None, study: dict | None, study_ok: bool) -> str:
    """The once-a-day summary. ``entries`` are the session's positions, ``exits`` the positions closed on
    ``day`` (any entry session), ``holding`` the active positions, ``daily`` the ledger's daily row and
    ``study`` the freshly loaded study document. The AI coach's notes and exception text never appear."""
    entered = [p for p in entries if (p.qty or 0) > 0]
    closed = [p for p in exits if (p.qty or 0) > 0]
    lines = [f"Daily summary for {day:%a %b} {day.day}"]
    if entered or closed:
        winners = sum(1 for p in closed if (p.pnl or 0.0) > 0)
        realized = sum(float(p.pnl or 0.0) for p in closed)
        lines.append(f"Trades: {_plural(len(entered), 'entry', 'entries')}, {_plural(len(closed), 'exit', 'exits')} "
                     f"({_plural(winners, 'winner', 'winners')}), realized {_money(realized)}")
    else:
        lines.append("Trades: none")
    equity = (daily or {}).get("end_equity")
    if isinstance(equity, (int, float)):
        change = (daily or {}).get("pnl")
        lines.append(f"Account: {_money(float(equity))}"
                     + (f" ({_money(float(change), sign=True)} today)" if isinstance(change, (int, float)) else ""))
    held = []
    for p in holding:
        qty = p.qty or p.planned_qty or 0
        held.append(f"{'short ' if p.side == 'short' else ''}{qty:g} {p.symbol} ({p.strategy})")
    lines.append("Holding: " + (", ".join(held) if held else "nothing"))
    if not study_ok:
        lines.append("Nightly study: FAILED; tomorrow trades on the previous settings.")
    else:
        strategies = (study or {}).get("strategies") or {}
        enabled = []
        for name, entry in strategies.items():
            weight = entry.get("weight") if isinstance(entry, dict) else None
            if isinstance(weight, (int, float)) and not isinstance(weight, bool) and weight > 0:
                enabled.append(f"{name} {weight:g}")
        lines.append("Nightly study: ok. Trading tomorrow: " + (", ".join(enabled) if enabled else "nothing is enabled"))
        board = (study or {}).get("scoreboard")
        if isinstance(board, str) and board.strip():  # written by trader/scoreboard.py, not by the AI
            lines.append(board[:1].upper() + board[1:])
    return "\n".join(lines)


# ---------------------------------------------------------------- heartbeat
def status_is_fresh(state_dir: Path, now: datetime) -> bool:
    try:
        status = json.loads((state_dir / "status.json").read_text(encoding="utf-8"))
        updated = parse_ts(status["updated_at"])
    except Exception:  # missing, unreadable or unparseable: not fresh
        return False
    age = (now - updated).total_seconds()
    if -60.0 <= age <= HEARTBEAT_MAX_AGE_SECONDS:
        return True
    # The engine marks itself busy (up to 45 minutes) while the nightly study blocks its loop.
    try:
        busy = parse_ts(status["busy_until"]) if isinstance(status.get("busy_until"), str) else None
    except (TypeError, ValueError, AttributeError):
        busy = None
    return (busy is not None and now < busy
            and (busy - updated).total_seconds() <= BUSY_MAX_AHEAD_SECONDS and age >= -60.0)


def heartbeat_once(state_dir: Path, url: str, transport: GetTransport, now: datetime) -> int | None:
    """Ping ``url`` when the engine's status is fresh. Returns the HTTP status, or None when it stayed silent."""
    if not status_is_fresh(state_dir, now):
        return None
    return transport(url, TIMEOUT_SECONDS)


def start_heartbeat(state_dir: Path, url: str | None, *, interval: float = 60.0,
                    transport: GetTransport | None = None,
                    stop: threading.Event | None = None) -> threading.Thread | None:
    """Ping an outside monitor every ``interval`` seconds while status.json is fresh. Silence (a dead or
    stuck engine) is what the monitor alerts on."""
    if not url:
        return None
    send = transport or _get
    halt = stop or threading.Event()

    def loop() -> None:
        last_warning: float | None = None
        while not halt.is_set():
            problem = None
            try:
                code = heartbeat_once(state_dir, url, send, datetime.now(UTC))
                if code is not None and not 200 <= code < 300:
                    problem = f"HTTP {code}"
            except Exception as exc:  # never log its text (it may carry the URL)
                problem = type(exc).__name__
            if problem is not None:
                stamp = time.monotonic()
                if last_warning is None or stamp - last_warning >= WARN_EVERY_SECONDS:
                    last_warning = stamp
                    log.warning("heartbeat ping failed (%s)", problem)
            halt.wait(interval)

    thread = threading.Thread(target=loop, name="heartbeat", daemon=True)
    thread.start()
    log.info("heartbeat started (every %.0f s while the engine status is fresh)", interval)
    return thread
