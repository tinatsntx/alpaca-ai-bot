"""Read-only end-of-day report for the paper trader (used by the scheduled check).

    .venv/Scripts/python.exe ops/render_dashboard/trader_daily_report.py [--date YYYY-MM-DD] [--wait-minutes N]

It never changes anything: the only remote command is a fixed read-only
Python snippet run over SSH on the Render worker (the ledger is opened with
mode=ro), and the broker cross-check uses GET requests to the paper API.
The last line is "HEADLINE: ..." for a notification. Secrets are never printed.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
TARGET = "srv-da7fcr2d0e5s73edq0p0@ssh.oregon.render.com"
STATE = "/var/lib/aab4/private/trader"

REMOTE = r'''
import glob, json, os, sqlite3, sys
state = "%(state)s"
day = %(day)r
out = {}
try:
    out["status"] = json.load(open(state + "/status.json"))
except Exception as exc:
    out["status_error"] = str(exc)
c = sqlite3.connect("file:" + state + "/trader.sqlite3?mode=ro", uri=True)
c.row_factory = sqlite3.Row
if day is None:
    row = c.execute("select max(session_date) from daily").fetchone()
    day = row[0]
out["day"] = day
q = lambda sql, args=(): [dict(r) for r in c.execute(sql, args)]
out["positions"] = q("select symbol,strategy,side,style,status,qty,entry_price,exit_price,stop,target,pnl,"
                     "r_multiple,exit_reason,opened_at,closed_at,session_date,notes from positions "
                     "where session_date=? or status in ('pending','open','closing') order by id", (day,))
out["signals"] = q("select strategy,outcome,count(*) n from signals where session_date=? group by 1,2", (day,))
out["skips"] = q("select substr(reason,1,60) reason,count(*) n from signals where session_date=? and "
                 "outcome!='submitted' group by 1 order by 2 desc limit 6", (day,))
out["problems"] = q("select at,level,kind,substr(message,1,200) message from events where at>=? and "
                    "level in ('warn','error') order by id", (day,))
out["daily"] = q("select * from daily where session_date=?", (day,))
report = state + "/reports/nightly-%%s.md" %% day
out["report"] = open(report).read() if os.path.exists(report) else None
lines = []
try:
    with open(state + "/logs/trader.log", errors="replace") as fh:
        lines = [l.rstrip() for l in fh if l.startswith(day) and (" WARNING " in l or " ERROR " in l or "Traceback" in l)]
except OSError:
    pass
out["log_problems"] = lines[-15:]
print(json.dumps(out, default=str))
'''


def remote(day: str | None) -> dict:
    code = REMOTE % {"state": STATE, "day": day}
    proc = subprocess.run(["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=20", TARGET, "python3 -"],
                          input=code, capture_output=True, text=True, timeout=120)
    lines = [ln for ln in proc.stdout.splitlines() if ln.startswith("{")]
    if not lines:
        raise SystemExit(f"could not read the worker (ssh exit {proc.returncode})")
    return json.loads(lines[-1])


def broker() -> dict:
    env = {}
    for line in (REPO / ".env").read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            k, v = line.split("=", 1)
            env[k.strip()] = v.strip().strip('"').strip("'")
    headers = {"APCA-API-KEY-ID": env["ALPACA_API_KEY"], "APCA-API-SECRET-KEY": env["ALPACA_SECRET_KEY"]}

    def get(path: str):
        req = urllib.request.Request("https://paper-api.alpaca.markets" + path, headers=headers)
        with urllib.request.urlopen(req, timeout=30) as r:
            return json.loads(r.read())

    return {"positions": get("/v2/positions"), "open_orders": get("/v2/orders?status=open&nested=true")}


def money(x) -> str:
    return "n/a" if x is None else f"{'+' if x >= 0 else '-'}${abs(x):,.2f}"


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--date")
    parser.add_argument("--wait-minutes", type=float, default=8)  # fits a 10-minute command timeout
    args = parser.parse_args()
    data = remote(args.date)
    deadline = time.monotonic() + args.wait_minutes * 60
    session_over = (data.get("status") or {}).get("phase") == "after close"
    while data["report"] is None and session_over and time.monotonic() < deadline:
        time.sleep(120)
        data = remote(data["day"])
    day = data["day"]
    rows = [p for p in data["positions"] if p["session_date"] == day]
    closed = [p for p in rows if p["status"] == "closed" and (p["qty"] or 0) > 0]
    wins = [p for p in closed if (p["pnl"] or 0) > 0]
    realized = sum(p["pnl"] or 0 for p in closed)
    daily = (data["daily"] or [{}])[0]
    status = data.get("status") or {}
    phase = status.get("phase", "unknown")
    day_pnl = daily.get("pnl")
    if day_pnl is None:  # day still in progress: use the live account change
        day_pnl = (status.get("account") or {}).get("day_pnl")
    active = [p for p in data["positions"] if p["status"] in ("pending", "open", "closing")]
    b = broker()
    held = {p["symbol"]: p for p in b["positions"]}
    protected = {o["symbol"] for o in b["open_orders"] if str(o.get("client_order_id", "")).startswith("t5-")}
    issues = []
    for p in active:
        if p["symbol"] not in held:
            issues.append(f"{p['symbol']}: ledger shows {p['status']} but the broker has no position")
        elif p["status"] == "open" and p["symbol"] not in protected:
            issues.append(f"{p['symbol']}: open position without a protective order at the broker")
    for sym in held:
        if sym not in {p["symbol"] for p in active}:
            issues.append(f"{sym}: broker position not owned by the bot (left untouched)")
    issues += [f"{e['level']}: {e['kind']} — {e['message']}" for e in data["problems"]]
    issues += data["log_problems"][-5:]
    if daily.get("halted"):
        issues.append(f"daily loss stop: {daily.get('halt_reason')}")

    print(f"# Paper trader report for {day}\n")
    if phase != "after close":
        print(f"NOTE: the session is not over yet (phase: {phase}, as of {status.get('updated_at_ny')}); "
              "numbers are so far today and the nightly study has not run.\n")
    print(f"Entries: {len([p for p in rows if (p['qty'] or 0) > 0 or p['status'] == 'pending'])}, "
          f"closed trades: {len(closed)} ({len(wins)} winners, {len(closed) - len(wins)} losers), "
          f"realized {money(realized)}; account change for the day {money(day_pnl)}.")
    for p in active:
        print(f"Holding: {p['side']} {p['qty']:g} {p['symbol']} ({p['strategy']}) from {p['entry_price']:.2f}, "
              f"stop {p['stop']:.2f}" + (f", broker P&L {money(float(held[p['symbol']]['unrealized_pl']))}"
                                        if p["symbol"] in held else ""))
    print("Problems: " + ("none" if not issues else ""))
    for i in issues:
        print(f"  - {i}")
    print("\n## Trades")
    for p in rows:
        print(f"- {p['symbol']} {p['side']} {p['qty']:g} {p['strategy']}: {p['status']} "
              f"{(p['entry_price'] or 0):.2f} -> {(p['exit_price'] or 0):.2f} {money(p['pnl']) if p['pnl'] is not None else ''} "
              f"{p['exit_reason'] or ''}")
    print("\n## Signals")
    print(", ".join(f"{s['strategy']} {s['outcome']} {s['n']}" for s in data["signals"]) or "none")
    print("Most common skip reasons: " + "; ".join(f"{s['reason']} ({s['n']})" for s in data["skips"]))
    report = data["report"]
    if report:
        table = [ln for ln in report.splitlines() if ln.startswith("| ") and not ln.startswith("| strategy")]
        print("\n## Tomorrow's settings (nightly study)")
        for ln in table:
            cells = [c.strip() for c in ln.strip("|").split("|")]
            if len(cells) >= 11:
                print(f"- {cells[0]}: weight {cells[9]} ({cells[10]}); recent {cells[5]}/trade over {cells[4]} trades")
        coach = report.split("## AI coach", 1)[1].split("_Backtests", 1)[0].strip() if "## AI coach" in report else ""
        print("\n## AI coach\n" + (coach or "no coach section"))
        if "## Scoreboard" in report:
            board = report.split("## Scoreboard", 1)[1].split("## What it studied", 1)[0].strip()
            print("\n## Scoreboard\n" + board)
    else:
        print("\nNightly report not written yet.")
    headline = (("(so far today) " if phase != "after close" else "")
                + f"Bot {day}: {len(closed)} trades, {len(wins)} wins, realized {money(realized)}, day {money(day_pnl)}; "
                f"{len(active)} held; " + ("no problems" if not issues else f"{len(issues)} issue(s)")
                + ("" if report else "; study pending"))
    if status.get("mode") != "PAPER":
        headline = "WARNING: status not PAPER — " + headline
    print(f"\nHEADLINE: {headline[:195]}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
