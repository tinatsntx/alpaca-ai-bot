# Render background-worker migration

This is a paper-only availability migration from the unreliable Windows
runtime to a paid Render background worker. It does not enable live trading,
alter the frozen strategy, relax an entry/risk/reconciliation gate, claim a
strategy edge, or transfer the existing Windows runtime state.

The Blueprint is deliberately a **background worker**, not a web service. It
has no public URL, one instance, and a persistent disk. The worker uses
Render's paid `1c-2g` plan (1 CPU / 2 GB): the kernel-proved memory limit
admits the bounded nightly research lane while the larger weekly lane remains
fail-closed. The persistent disk retains the durable single-writer state.

## Fixed deployment contract

| Item | Fixed value | Why |
| --- | --- | --- |
| Blueprint | `render.yaml` | Reviewable worker-only deployment definition. |
| Service | `alpaca-paper-worker` | Exact Render worker identity expected by the runtime contract. |
| Runtime | Docker / Python 3.12 | Isolates the bot from the Windows task and socket runtime. |
| Source root | `/opt/aab4` | Root-owned, non-writable application source. |
| Image identity | `/etc/aab4-render-image` | Root-owned `0444` marker keeps Render gates active even if a child removes mutable environment metadata, without contaminating the shared `/opt/aab4` systemd checkout profile. |
| Disk root | `/var/lib/aab4` | Render-managed persistent disk mount, fixed at `root:1000` mode `2775`. |
| State root | `/var/lib/aab4/private` | Worker-owned private child, fixed at `aab4:aab4` mode `0700`. |
| Disk | `alpaca-paper-state`, 1 GB | Durable autonomy receipts, leases, and reconciliation state. |
| Credentials | Render secret file `paper.env` at `/etc/secrets/paper.env` | Private paper credentials stay outside Git, the image, and the disk. |
| Repository credential path | `/opt/aab4/.env` | Root-created symlink to the secret file; preserves the fixed application interface. |
| Process user | `aab4` (UID/GID 10001) | The application process never runs as root. |
| Shutdown handling | Persistent-disk service default | Render forbids a custom maximum shutdown delay on disk-backed services; the child enters fail-closed recovery on SIGTERM within the platform window. |
| Deployment policy | Manual (`autoDeployTrigger: off`) | Every source release is deliberately deployed after verification. |
| Compute plan | `1c-2g` (1 CPU / 2 GB) | Nightly research requires a kernel-proved 2 GB cgroup; weekly remains deferred below 4 GB. |
| Operator dashboard | Owner-only ChatGPT Site plus `127.0.0.1:8765` fallback | Fixed-origin one-way sanitized relay; full local read-only fallback over an authenticated SSH tunnel. |

The Docker image adds `aab4` to Render's secret-file group (GID 1000) solely
so the worker can read `/etc/secrets/paper.env`. It does not copy the secret
into the image, source tree, build logs, shell history, or persistent disk.

## One-time service setup

Perform these steps only from the Render account that owns the GitHub
repository, after the reviewed `render.yaml`, `Dockerfile.render`, and runtime
module have been committed to `main`.

1. In Render, create a Blueprint from
   `https://dashboard.render.com/blueprint/new?repo=https://github.com/tinatsntx/alpaca-ai-bot`.
   Review that it creates only `alpaca-paper-worker`, of type **Background
   Worker**, on the `1c-2g` plan, with the `alpaca-paper-state` disk mounted
   at `/var/lib/aab4`.
2. Create the service. Until its secret file exists, startup fails closed and
   Render may restart it; no phase or order can start.
   Do not substitute a web service, cron job, or a second worker.
3. In the service's **Environment** settings, add a **Secret File** named
   `paper.env`. Its contents must be the existing rotated paper-only `.env`
   content, including `AAB4_CREDENTIALS_ROTATED=true`. Do not add a generic
   broker endpoint, a paper/live toggle, a dashboard URL, or any credential as
   a normal source-controlled environment variable.
   Also set the Blueprint-requested `AAB4_RENDER_CUTOVER_EPOCH` to a newly
   generated 32-character lowercase hexadecimal value. It is not a credential;
   it is an external generation fence for this disk cutover.
4. Redeploy manually after adding the secret file and verify that the worker is alive in
   `AAB4_RENDER_OWNER_BOOTSTRAP_REQUIRED`. This proves the image, source,
   secret-file, and disk boundary without starting a trading phase.
5. While the worker is still bootstrap-blocked, use the Render Shell for this
   exact worker to perform the one permitted read-only dedicated-account
   enrollment:

   ```sh
   python -I -B /opt/aab4/ops/render_worker/isolated_launcher.py --enroll-paper-account --confirmation ENROLL_DEDICATED_ALPACA_PAPER_ACCOUNT_READ_ONLY
   ```

   This fixed command proves the host and secret boundary, performs exactly one
   paper-account GET, writes only the private account binding to the persistent
   disk, submits zero orders, and requires a restart. The general
   `alpaca_bot.cli enroll-paper-account` entry is rejected on Render. Never
   auto-enroll or infer that an account is dedicated.
6. Before enabling Render, stop the Windows worker and disable its six
   scheduled tasks from an Administrator terminal. Prove that no Windows phase
   or executor lease remains active and reconcile the paper account to flat,
   with no AAB4-owned open order, open position, or `submit_unknown` outcome.
   The Windows and Render state roots do not share a lease, so they must never
   hold paper-entry authority at the same time.
7. Only after that cutover proof, use the Render Shell for this exact worker to
   record the one-time paper-only owner approval:

   ```sh
   python -I -B /opt/aab4/ops/render_worker/isolated_launcher.py --authorize-bootstrap --acknowledgement ENABLE_AUTONOMOUS_ALPACA_PAPER_ORDERS_WITHIN_FIXED_LIMITS
   ```

   This command verifies the current Render service, sealed source, disk,
   secret file, exact previously enrolled dedicated paper account, paper-only
   policy, and credential-rotation marker before it writes the autonomy receipt.
   The normal worker never runs this command or
   synthesizes the acknowledgement. A replacement disk has no receipt and
   therefore requires a new explicit owner command. Later verified releases do
   not require recurring bootstrap approval because the current commit and
   sealed source/dependency image are independently re-proved on every phase,
   while the stable service, disk generation, and policy remain owner-bound.
8. On every later release,
   verify the exact commit, worker type, one-instance count, disk mount, and
   secret-file name before requesting a deployment.

The secret is injected by Render at `/etc/secrets/paper.env` at runtime. The
image's `/opt/aab4/.env` symlink must resolve to exactly that path. Do not
commit `.env`, create an image layer containing credentials, or copy the
secret to `/var/lib/aab4` or its private state child.

## Bootstrap and cutover boundary

A new disk is intentionally a fresh runtime. Do **not** copy the Windows
`runtime/`, databases, logs, leases, session records, broker evidence, or
credentials into Render. The Render worker must complete the ordinary
paper-only bootstrap/reconciliation path for that fresh state after the exact
owner command above; it must not
inherit an active Windows session or entry authority.

Never resume from a restored or cloned Render disk. A rotated
`AAB4_RENDER_CUTOVER_EPOCH` deliberately makes its old approval unusable and
the owner command will not overwrite it. After broker-truth reconciliation,
provision a fresh empty disk with a new epoch and issue a fresh approval; retain
the old disk read-only for audit. A normal empty replacement disk likewise
requires a new epoch and explicit approval.

Keep Render bootstrap-blocked while its host, disk, and secret boundary are
being proved, and perform only the explicit read-only account enrollment.
Then deliberately stop/disable the Windows task set and prove
the flat/no-owned-open-order/no-submit-unknown cutover before issuing the
Render owner command. Retain Windows state and logs for incident and
reconciliation review; do not delete them. No order is required to prove
availability, and a green heartbeat is not proof that an order was placed.

## Deployment and rollback checks

Before a manual deploy, validate the Blueprint and the reviewed source release.
After it starts, inspect Render's worker logs and service metadata without
printing the secret or broker payloads. Confirm all of the following:

- The running service is a Background Worker named `alpaca-paper-worker`, not
  a public service and not a cron job.
- It runs one instance from the expected Git commit, with the 1 GB disk mounted
  at `/var/lib/aab4` and manual deployment still selected.
- The worker runs as `aab4`, source under `/opt/aab4` is not writable by that
  user, and application state is confined to `/var/lib/aab4/private` beneath
  the Render-managed disk root.
- `/opt/aab4/.env` is the exact secret-file symlink, no private file appears
  in the image build context, and logs contain no secrets.
- The application reports paper-only, preserves fixed paper routing, and
  enters a safe stopped state on a missing/tampered deployment proof.

If the worker becomes unhealthy, stop/deploy it through Render and preserve
the disk for reconciliation. Never erase the disk or secret file during an
incident. A rollback deploy must use a previously verified source commit and
must still pass the fresh host, credential, paper-only, ownership, and
reconciliation gates. It must not resurrect an expired Windows session or
broaden broker authority.

On SIGTERM, the worker signals both phase process groups and waits for every
process in each group. A credentialed CLI child converts interruption into the
existing fail-closed broker outcome handling, releases its lease, and writes an
immutable `AAB4_RENDER_INTERRUPTED_SESSION_V1` receipt that explicitly refuses
to infer flatness. The shared in-process cancellation fence prevents a day
engine, arm path, or broker factory from starting after termination is
requested. On restart the runtime reads the receipt, revokes entry authority,
and permits only the existing recovery path. The fence is resolved only by a
trusted `OWNER_SCOPED_LIFECYCLE_COMPLETE` receipt with durable lifecycle and
state-integrity proof; that recovery may perform owned-only cancel/exit if
broker truth requires it. A missing shutdown receipt is never treated as proof
of a clean stop.

## Private operator dashboard

After bootstrap, the worker also serves the complete sanitized dashboard on
its own loopback interface. Render does not route traffic to that listener.
Use the pinned SSH tunnel and local approval companion documented in
`docs/RENDER_OPERATOR_DASHBOARD.md`. The remote dashboard has no POST control,
broker, order, source-write, Git, or deployment authority; draft application
runs only from the clean local development checkout.

## Explicit exclusions

This package does not grant live-order authority, create a public web
dashboard, or retire Windows tasks. The repository contains no credential
value and the Blueprint intentionally omits all secret material.
