"""Read-only status page on 127.0.0.1 (reach it through the SSH tunnel).

It only reads status.json and the latest nightly report. It has no buttons,
no order entry, and binds to loopback only.
"""

from __future__ import annotations

import html
import json
import logging
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

log = logging.getLogger(__name__)


def _money(value) -> str:
    try:
        return f"${float(value):,.2f}"
    except (TypeError, ValueError):
        return "n/a"


def render(state_dir: Path) -> str:
    try:
        status = json.loads((state_dir / "status.json").read_text(encoding="utf-8"))
    except (OSError, ValueError):
        status = {}
    try:
        report = (state_dir / "reports" / "latest.md").read_text(encoding="utf-8")
    except OSError:
        report = "No nightly report yet."
    e = html.escape
    acct = status.get("account") or {}
    today = status.get("today") or {}
    pos_rows = "".join(
        f"<tr><td>{e(str(p.get('symbol')))}</td><td>{e(str(p.get('side')))}</td><td>{e(str(p.get('qty')))}</td>"
        f"<td>{e(str(p.get('strategy')))}</td><td>{e(str(p.get('style')))}</td><td>{e(str(p.get('status')))}</td>"
        f"<td>{_money(p.get('entry'))}</td><td>{_money(p.get('stop'))}</td><td>{_money(p.get('target'))}</td>"
        f"<td>{_money(p.get('last'))}</td></tr>"
        for p in status.get("positions") or []
    ) or "<tr><td colspan=10>No open bot positions</td></tr>"
    strat_rows = "".join(
        f"<tr><td>{e(name)}</td><td>{e(str(v.get('weight')))}</td><td><code>{e(json.dumps(v.get('params')))}</code></td>"
        f"<td>{e(str(v.get('note') or ''))}</td></tr>"
        for name, v in (status.get("strategies") or {}).items()
    ) or "<tr><td colspan=4>Defaults (no nightly study yet)</td></tr>"
    errors = "".join(f"<li>{e(x)}</li>" for x in status.get("recent_errors") or []) or "<li>none</li>"
    halted = status.get("halted")
    banner = (f"<p class=warn>Halted: {e(str(status.get('halt_reason')))}</p>" if halted else "") + (
        "<p class=warn>Paused by operator (PAUSE file present)</p>" if status.get("paused") else "")
    pnl = acct.get("day_pnl")
    return f"""<!doctype html><html><head><meta charset=utf-8><meta http-equiv=refresh content=30>
<meta name=viewport content="width=device-width,initial-scale=1"><title>Paper Trader</title>
<style>body{{font:14px system-ui,sans-serif;margin:16px;max-width:1100px;background:#fafafa;color:#222}}
table{{border-collapse:collapse;width:100%;margin:8px 0 16px}}td,th{{border:1px solid #ddd;padding:4px 6px;text-align:left}}
th{{background:#f0f0f0}}.warn{{background:#fff3cd;padding:8px;border:1px solid #e0c060}}
.kpi span{{display:inline-block;margin-right:18px}}pre{{white-space:pre-wrap;background:#fff;border:1px solid #ddd;padding:10px}}
@media (prefers-color-scheme:dark){{body{{background:#161616;color:#ddd}}th{{background:#262626}}td,th{{border-color:#333}}pre{{background:#1e1e1e;border-color:#333}}}}</style>
</head><body><h1>Paper Trader <small>(paper only)</small></h1>{banner}
<p class=kpi><span>Phase: <b>{e(str(status.get('phase', 'unknown')))}</b></span><span>Updated: {e(str(status.get('updated_at_ny', 'n/a')))}</span></p>
<p class=kpi><span>Equity: <b>{_money(acct.get('equity'))}</b></span><span>Day P&amp;L: <b>{_money(pnl)}</b> ({e(str(acct.get('day_pnl_pct', 'n/a')))}%)</span>
<span>Entries today: {e(str(today.get('entries', 0)))}</span><span>Closed: {e(str(today.get('closed_trades', 0)))} (wins {e(str(today.get('wins', 0)))})</span>
<span>Realized: {_money(today.get('realized_pnl'))}</span><span>Signals: {e(str(today.get('signals', 0)))} ({e(str(today.get('signals_submitted', 0)))} sent)</span></p>
<h2>Open positions</h2><table><tr><th>Symbol</th><th>Side</th><th>Qty</th><th>Strategy</th><th>Style</th><th>Status</th><th>Entry</th><th>Stop</th><th>Target</th><th>Last</th></tr>{pos_rows}</table>
<h2>Strategies (from nightly study {e(str(status.get('learned_as_of') or 'n/a'))})</h2>
<table><tr><th>Strategy</th><th>Weight</th><th>Settings</th><th>Note</th></tr>{strat_rows}</table>
<h2>Recent errors</h2><ul>{errors}</ul>
<h2>Latest nightly report</h2><pre>{e(report)}</pre></body></html>"""


def serve(state_dir: Path, port: int, host: str = "127.0.0.1") -> ThreadingHTTPServer | None:
    if port <= 0:
        return None

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):  # noqa: N802
            if self.path.startswith("/status.json"):
                body = (state_dir / "status.json").read_bytes() if (state_dir / "status.json").exists() else b"{}"
                ctype = "application/json"
            elif self.path.startswith("/report"):
                path = state_dir / "reports" / "latest.md"
                body = path.read_bytes() if path.exists() else b"No report yet."
                ctype = "text/plain; charset=utf-8"
            else:
                body = render(state_dir).encode("utf-8")
                ctype = "text/html; charset=utf-8"
            self.send_response(200)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, fmt, *args):  # keep request noise out of the logs
            pass

    try:
        server = ThreadingHTTPServer((host, port), Handler)
    except OSError as exc:
        log.warning("dashboard not started on %s:%s: %s", host, port, exc)
        return None
    threading.Thread(target=server.serve_forever, name="dashboard", daemon=True).start()
    log.info("dashboard on http://%s:%s/", host, port)
    return server
