# Render operator dashboard

The Render deployment remains a private paid **background worker**.  It does
not expose a public dashboard URL.  On Windows, the operator view is provided
by a local companion and a pinned SSH tunnel:

```powershell
Set-Location C:\path\to\alpaca-ai-bot
.\ops\render_dashboard\open_render_dashboard.ps1
```

The wrapper verifies the exact Render Oregon `ssh-ed25519` host key, uses the
existing `%USERPROFILE%\.ssh\id_ed25519` identity, forwards only
`127.0.0.1:18765` to the worker's loopback dashboard at `127.0.0.1:8765`,
starts the local companion at `http://127.0.0.1:8765/`, and opens the browser.
It invokes SSH with `-N -T`; no remote shell command is accepted.  Leave the
PowerShell window open while using the dashboard and press `Ctrl+C` to stop
the local companion and tunnel together.

The local companion keeps the previous dashboard pages and status projection:

- `/` — safety, models, research/evaluation, market data, session/autonomy,
  scheduler, reconciliation, risk, and advancement evidence;
- `/brain` — the verified generated Brain view;
- `/approvals` — the overnight framework-draft queue and approval history; and
- `/approvals/job?id=...` — a bounded approval-job receipt/status view.

Status is fetched from the tunnel as sanitized JSON and cached locally under
`runtime/render_operator/` for a last-known-good display.  Missing or older
remote draft routes leave the dashboard available and show an explicit
degraded/empty queue state; they never turn a missing endpoint into approval
authority.

## Reviewing overnight findings

The worker exposes only inert, content-addressed framework drafts.  The
companion rechecks each draft's canonical SHA-256 filename, exact
`framework-change-draft-v1` schema, integrity block, radar data, and authority
block before writing it to the local `runtime/brain/drafts/` queue.  The
Render worker itself never applies a draft and never receives Git or source
write authority.

To approve a finding:

1. Open **Draft approvals** and inspect the summary, safety classification,
   critical paths, and reseal flag. Before approval, open the exact verified
   draft JSON at `/api/draft?id=<draft-id>` to review the complete diff,
   touched paths, and test transcript.
2. Ensure the local checkout is clean and is the reviewed development
   checkout.  The companion refuses to start an approval from a dirty or
   non-Git checkout.
3. Type the exact lowercase word `approve` for that draft.

Approval writes an immutable owner-decision receipt under
`runtime/brain/approvals/owner-decisions/`. It does not execute the draft,
modify source, invoke the application pipeline, run Git writes, push, deploy,
or activate trading. After approval, ask Codex to apply the approved finding;
that separate reviewed release step revalidates the exact content-addressed
draft, runs the required test batteries, and performs any owner-authorized
source publication and Render deployment.

The local companion has no order-entry route and no kill-switch route.  Paper
only remains locked, live-money authority remains structurally forbidden, and
missing status, missing drafts, invalid hashes, authority mismatches, or
remote disconnects fail closed.
