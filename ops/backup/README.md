# Nightly ledger backup (owner side)

The bot's ledger (`trader.sqlite3`) is the only record of which positions the bot owns. The bot will not
manage a position it has no ledger row for, so losing the ledger would strand open paper positions.
The ledger lives on the Render worker's disk. This tool pulls a verified copy to this PC every night.

It uses your existing SSH access to the worker (the same SSH target as
`ops/render_dashboard/trader_daily_report.py`). No new credential is added to the worker, and nothing on
the worker's disk is changed: the worker side only reads the ledger and builds the archive in a
temporary folder that it deletes afterwards.

## What is backed up

- `trader/trader.sqlite3`: a consistent snapshot of the ledger, taken with SQLite's backup API while the
  bot keeps running.
- `trader/learning/` (including `history/`): the nightly study's settings and history.
- `trader/reports/`: the nightly reports.
- `trader/status.json`: the bot's latest status file.
- `trader/logs/trader.log*`: the bot's log files.
- `autonomy/sites_relay_sequence_v2.json`, if present.
- `manifest.json`: when the snapshot was taken (worker clock), the ledger checksum, row counts, and the
  list of files.

Not backed up: `trader/cache/` (market bars; the bot downloads them again) and everything else on the disk.

## Where copies go

By default: `AlpacaBotBackups` inside your OneDrive folder (found from the `OneDrive` or
`OneDriveConsumer` environment variable). Use `--dest DIR` to pick another folder. The tool refuses
a folder inside this repository.

Each run stores `aab4-backup-YYYYMMDD-HHMMSS.tar.gz` (UTC time of the snapshot) and updates
`latest.json`, which names the newest verified archive. An archive is stored only after it passes every
check below.

## Running it by hand

```powershell
.venv\Scripts\python.exe ops\backup\pull_backup.py
.venv\Scripts\python.exe ops\backup\pull_backup.py --dest D:\SomeFolder
```

On success it prints one line: the archive name, its size, the row counts, and how many archives were
kept and deleted. On failure it prints which step failed (`connect`, `snapshot`, `verify`, `store` or
`prune`) and exits with a non-zero code.

Checks before an archive is stored: the transfer length and checksum; the archive opens and has only
plain files and folders; the manifest is the expected kind; the ledger checksum matches; SQLite's
`integrity_check` says `ok`; the row counts of `positions`, `signals`, `daily`, `events` and `kv` match
the manifest; and `learning/current.json`, if present, is valid JSON.

## Scheduling it

`ops\backup\register_backup_task.ps1` registers a Windows scheduled task named `paper-bot-ledger-backup`
that runs daily at 17:30 local time, only while you are signed in (so no password is stored). If the
PC was off at 17:30, it runs at the next chance.

```powershell
powershell -ExecutionPolicy Bypass -File ops\backup\register_backup_task.ps1 -WhatIf      # show, change nothing
powershell -ExecutionPolicy Bypass -File ops\backup\register_backup_task.ps1              # register
powershell -ExecutionPolicy Bypass -File ops\backup\register_backup_task.ps1 -Unregister  # remove
```

A console window opens briefly while the task runs.

## Restore drill (check that a backup is usable)

```powershell
.venv\Scripts\python.exe ops\backup\pull_backup.py --verify-only "$env:OneDrive\AlpacaBotBackups\aab4-backup-YYYYMMDD-HHMMSS.tar.gz"
```

This repeats every check on the archive. Then it opens a temporary copy of the ledger with the bot's own
ledger code and prints the active positions (symbol, side, quantity, strategy), the latest five daily
rows (date, start and end equity, P&L), and the row counts. It never changes the archive. Do this every
month or so.

## Retention

The tool keeps the newest 30 archives (`--keep-daily`). It also keeps the earliest archive of each of the
last 12 calendar months (`--keep-monthly`) and deletes the rest. It only deletes files in the
destination whose names look exactly like `aab4-backup-YYYYMMDD-HHMMSS.tar.gz`. If verification fails,
nothing is deleted on that run.

## Slack messages

If a Slack webhook is configured (`TRADER_SLACK_WEBHOOK_URL` in the environment or in the repo's `.env`,
and it is a `https://hooks.slack.com/services/...` address), the tool posts one fixed sentence when
something goes wrong. A successful run sends nothing.

- "Paper bot: nightly backup failed at the `<step>` step." No new archive was stored. Run the tool by hand
  to see the step and a short reason. `connect` usually means SSH could not reach the worker; `snapshot`
  means the worker could not build the archive; `verify` means the copy was damaged or failed a check;
  `store` means the destination folder could not be found or written; `prune` means old copies could not
  be deleted, but the new one was stored.
- "Paper bot: backup pulled, but the worker's status file is stale." The backup is fine, but the bot's
  status file was more than 15 minutes older than the snapshot (or missing). The bot may be stuck or
  stopped. Check the worker.

## Render's own snapshots

Render also keeps seven daily snapshots of the worker's whole disk. These snapshots are a second line
of defence and can be restored from the Render dashboard. This tool gives you an off-Render copy that
you can check yourself.

## Restoring the ledger onto the worker

> **NOT REHEARSED.** This procedure has not been tried against the live worker. Do it only with the
> market closed, only with the bot engine stopped, and only with the owner's explicit go-ahead. Never
> delete the current ledger. Move it aside so you can undo the restore.

1. **Pick and check the archive.** Run the restore drill (`--verify-only`) on the archive you want to
   restore. Check that the active positions it prints match the paper positions the bot should own.
   Note the archive's snapshot checksum from `latest.json` or from `manifest.json` in the archive.
2. **Extract the ledger file on this PC** into an empty folder outside the repo:
   `tar -xzf <archive> -C <empty folder> trader/trader.sqlite3 manifest.json`
3. **Stop the engine, but keep the worker reachable.** The disk can only be reached over SSH while the
   service is running. In the Render dashboard, temporarily change the worker's start command to an idle
   command such as `sleep infinity`, then deploy it. Wait until the deploy is live. Confirm over SSH that
   no `trader` process is running (`ps aux | grep -i trader`).
4. **Move the current files aside** (do not delete them). In the state folder
   `/var/lib/aab4/private/trader/`, rename `trader.sqlite3`, plus `trader.sqlite3-wal` and
   `trader.sqlite3-shm` if they exist, by adding a suffix such as `.before-restore-YYYYMMDD`.
5. **Copy the snapshot up.** From a Command Prompt (`cmd.exe`, not PowerShell, because PowerShell can
   damage binary data in pipes), use the SSH target from `trader_daily_report.py`:
   `ssh <target> "cat > /var/lib/aab4/private/trader/trader.sqlite3.restore" < <folder>\trader\trader.sqlite3`
6. **Check the copy on the worker.** Run `sha256sum /var/lib/aab4/private/trader/trader.sqlite3.restore`.
   It must equal the manifest's `snapshot_sha256`. If it does not, stop and copy the file again.
7. **Put it in place.** Rename `trader.sqlite3.restore` to `trader.sqlite3`.
8. **Start the bot again.** Restore the original start command in the Render dashboard and deploy, still
   with the market closed. Then check the status page and the next daily report. Compare the bot's owned
   positions with the paper account. The bot only manages positions that have a ledger row.
9. **Undo, if needed.** Stop the engine as in step 3, move the restored file aside, rename the
   `.before-restore-…` files back, and start the bot again.
