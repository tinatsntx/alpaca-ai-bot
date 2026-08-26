# Linux systemd migration and rollback

This is a paper-only migration package, not an activation instruction. It does
not move the Windows runtime in place, create a cloud resource, or change the
broker account. WSL2 and Docker Desktop are explicitly unsupported targets.
Choose a separately administered Linux host first; no destination is implied by
this repository.

The package keeps source, private state, and credentials in three fixed roots:

| Purpose | Example fixed root | Ownership |
| --- | --- | --- |
| Read-only source checkout | `/opt/aab4` | deployment administrator |
| Durable private state | `/var/lib/aab4` | `aab4:aab4`, mode `0700` |
| External paper credentials | `/etc/aab4/paper.env` | `root:aab4`, mode `0640` |

The rendered units have no live endpoint setting or generic broker-endpoint
override. The existing fixed paper-only application invariant remains the
authority boundary. The repository package neither reads the credential file
nor ships one. systemd bind-mounts the separately provisioned regular file
read-only at the otherwise absent checkout path `/opt/aab4/.env` inside the
service namespace, preserving the existing configuration interface without
putting private material in source control.

## Offline review before a host is selected

From a clean source checkout, produce a hash-only inventory. This command reads
only reviewed source files, prints relative paths, byte counts, and SHA-256s,
and never copies `.env`, credentials, runtime state, logs, or databases.

```bash
python -m ops.linux_systemd.linux_systemd inventory \
  --source-repository-root "$(pwd)" > /tmp/aab4-migration-inventory.json

python -m ops.linux_systemd.linux_systemd verify-inventory \
  --source-repository-root "$(pwd)" \
  --inventory /tmp/aab4-migration-inventory.json
```

Render the exact target contract to a disposable staging directory, then verify
it. These commands do not call `systemctl`, create a Linux user, write state, or
enable anything.

```bash
install -d -m 0700 "$HOME/aab4-systemd-review"
stage="$HOME/aab4-systemd-review/units"
install -d -m 0700 "$stage"
```

Use the resulting private `$stage` directory below.
The renderer rejects writable, symlink, or reparse-point staging ancestors
(including shared `/tmp`) and atomically replaces only its expected
unit/manifest files.

```bash
python -m ops.linux_systemd.linux_systemd preflight \
  --repository-root /opt/aab4 --state-root /var/lib/aab4 \
  --service-user aab4 --python-path /opt/aab4/.venv/bin/python \
  --credential-file /etc/aab4/paper.env

python -m ops.linux_systemd.linux_systemd render \
  --repository-root /opt/aab4 --state-root /var/lib/aab4 \
  --service-user aab4 --python-path /opt/aab4/.venv/bin/python \
  --credential-file /etc/aab4/paper.env --output-dir "$stage"

python -m ops.linux_systemd.linux_systemd verify \
  --repository-root /opt/aab4 --state-root /var/lib/aab4 \
  --service-user aab4 --python-path /opt/aab4/.venv/bin/python \
  --credential-file /etc/aab4/paper.env --output-dir "$stage"
```

The renderer is idempotent but intentionally refuses a staging directory that
contains unexpected files. Treat its manifest and the inventory as review
evidence; neither proves broker connectivity, market-data entitlement, or a
strategy edge.

On the destination host, repeat the preflight command with `--verify-host`
after the service account, state root, and external credential have been
provisioned. It proves metadata only: source is a regular no-link root-owned
`0600`/`0640` file readable by the configured service account, while the source
checkout has no `.env` before the bind mount. It never reads credential bytes.

## Destination-host procedure — explicit operator action

Do this only in an approved maintenance window after the Windows worker is
confirmed stopped and its durable state has been preserved separately. Do not
copy the old `runtime/`, `.env`, database, lease, or log directories. A fresh
Linux state root must pass normal startup/reconciliation gates; it does not
inherit session or order authority from Windows.

1. Create the non-login system account and private state root. The service must
   not run as root.

   ```bash
   sudo useradd --system --user-group --home-dir /nonexistent --shell /usr/sbin/nologin aab4
   sudo install -d -o aab4 -g aab4 -m 0700 /var/lib/aab4
   ```

2. Deploy a reviewed source checkout at `/opt/aab4`, build its fixed virtual
   environment by your normal offline deployment procedure, and make the source
   tree non-writable by `aab4`.
3. Provision `/etc/aab4/paper.env` out of band. It must contain only the
   existing paper credentials and rotation acknowledgement, be owned by
   `root:aab4`, and have mode `0640`. The checkout itself must have no `.env`.
   Never put either path in the migration inventory.
4. Copy only the verified rendered unit files into `/etc/systemd/system/` using
   an explicit operator command. Re-run the verifier against the staged bytes
   before the copy. Also copy the rendered `aab4-linux-installation.json` to
   `/etc/aab4/systemd-installation.json` as a root-owned `0644` file. The units
   bind-mount that separate immutable receipt read-only; it cannot satisfy the
   Windows task receipt and the service account cannot modify it. The repository
   renderer never performs either privileged copy for you. Immediately after
   the copy, reverify the exact installed unit bytes and reject AAB4 drop-ins
   before any daemon reload:

   Copy the separately rendered `aab4-runtime.sha256` to
   `/etc/aab4/runtime.source.sha256` as root-owned `0444`. Install the rendered
   `aab4-seal-runtime.sh` at `/usr/local/sbin/aab4-seal-runtime` mode `0555`,
   `aab4-runtime-seal.py` at `/usr/local/libexec/aab4-runtime-seal.py` mode
   `0444`, and `aab4-runtime-gate.c` at
   `/usr/local/libexec/aab4-runtime-gate.c` mode `0444`. Compile that exact
   receipt-bound C source with the operating-system compiler into a static
   `/usr/local/libexec/aab4-verify-runtime` mode `0555`; reject a binary for
   which `readelf -l` reports a program interpreter. The compiler command must
   run with an empty fixed environment and must not execute any checkout or
   virtualenv interpreter.

   Run `/usr/local/sbin/aab4-seal-runtime` as root. Its wrapper clears loader,
   locale, and Python injection variables and invokes only the fixed root-owned
   `/usr/bin/python3.12`, never the virtualenv interpreter. The stdlib-only
   sealer validates the reviewed source manifest, direct virtualenv interpreter
   link, `pyvenv.cfg`, complete dependency and stdlib trees, startup launchers,
   loader cache/config, and a bounded transitive ELF `PT_INTERP`/`DT_NEEDED`
   graph using absolute `readelf` and `ldconfig` (never `ldd`). It requires
   `/etc/ld.so.preload` to be absent and binds every loader-visible symlink hop,
   link target, resolved ELF, exact mode, owner, group, and link count. It
   atomically writes the final manifest, native graph, and root-owned
   runtime-seal receipt.
   The static native gate is both `ExecCondition` and `ExecStartPre`, so all
   metadata and hashes are validated before project Python can start and a
   second failure marks the unit failed.

   Example target commands (after re-verifying the staged hashes):

   ```bash
   sudo install -o root -g root -m 0444 "$stage/aab4-runtime.sha256" /etc/aab4/runtime.source.sha256
   sudo install -o root -g root -m 0555 "$stage/aab4-seal-runtime.sh" /usr/local/sbin/aab4-seal-runtime
   sudo install -o root -g root -m 0444 "$stage/aab4-runtime-seal.py" /usr/local/libexec/aab4-runtime-seal.py
   sudo install -o root -g root -m 0444 "$stage/aab4-runtime-gate.c" /usr/local/libexec/aab4-runtime-gate.c
   sudo env -i PATH=/usr/bin:/bin LC_ALL=C /usr/bin/cc -static -O2 -Wall -Wextra -Werror -std=c11 \
     /usr/local/libexec/aab4-runtime-gate.c -o /usr/local/libexec/aab4-verify-runtime
   sudo chown root:root /usr/local/libexec/aab4-verify-runtime
   sudo chmod 0555 /usr/local/libexec/aab4-verify-runtime
   sudo /usr/local/sbin/aab4-seal-runtime
   sudo /usr/local/libexec/aab4-verify-runtime  # expected to fail until the bound marker below exists
   ```

   ```bash
   python -m ops.linux_systemd.linux_systemd verify-installed \
     --repository-root /opt/aab4 --state-root /var/lib/aab4 \
     --service-user aab4 --python-path /opt/aab4/.venv/bin/python \
     --credential-file /etc/aab4/paper.env \
     --installation-file /etc/aab4/systemd-installation.json \
     --unit-directory /etc/systemd/system
   ```

5. Inspect the units with `systemd-analyze verify` and confirm the effective
   user, `UMask=0077`, `NoNewPrivileges=true`, read-only source root, writable
   state root, and bounded watchdog restart policy.
6. Fresh state remains `BOOTSTRAP_REQUIRED`. The only Linux acknowledgement
   path is the unenableable, owner-invoked `aab4-bootstrap.service`: after
   reviewing the receipt, root creates the root-owned approval marker
   `/etc/aab4/linux-bootstrap-approved` and deliberately starts that single
   unit once. No timer references it; rendering never creates the marker or
   acknowledges bootstrap. The Linux receipt and marker cannot satisfy the
   Windows task receipt.

   ```bash
   seal_sha=$(/usr/bin/sha256sum /etc/aab4/runtime-seal.receipt | /usr/bin/cut -d ' ' -f 1)
   printf 'AAB4_LINUX_BOOTSTRAP_APPROVED_V2\nruntime_seal_receipt_sha256=%s\n' "$seal_sha" | \
     sudo tee /etc/aab4/linux-bootstrap-approved >/dev/null
   sudo chown root:root /etc/aab4/linux-bootstrap-approved
   sudo chmod 0400 /etc/aab4/linux-bootstrap-approved
   sudo /usr/local/libexec/aab4-verify-runtime
   sudo systemctl start aab4-bootstrap.service
   sudo systemctl status --no-pager aab4-bootstrap.service
   ```
7. The following is a separate deliberate activation decision, not part of
   rendering or installation. After a full offline/preflight review, run
   `systemctl daemon-reload`, enable only the chosen `aab4-*.timer` units and
   `aab4-watchdog.service`, then inspect status. Do not enable a unit merely
   because it rendered successfully.

The watchdog is a single long-running 300-second control loop. Premarket,
session, session-end, nightly, and weekly are individual `Type=oneshot`
services triggered by explicit America/Chicago timers. Each phase `BindsTo` the
watchdog, so an active phase stops if watchdog health is lost. Application leases and
paper-only gates remain required; a systemd timer does not confer order
authority.

The runtime host contract does not trust the rendered manifest. Before an
autonomy phase it independently checks the actual non-root process, `Umask`,
`NoNewPrivileges`, empty effective/bounding capability sets, systemd cgroup,
read-only credential bind mount, source ownership/ancestor permissions, and
private-state ownership/mode. A failed check is a safe stop before controller,
storage, credential, broker, or order side effects.

The runner captures child output and writes only fixed JSON fields to journald:
phase, exit code, and an allowlisted status token. Raw child stderr, provider
responses, and credential-shaped text are not forwarded.

## Rollback and uninstall

Rollback starts by disabling future unit starts and stopping the watchdog. Do
not delete the state root or credential file as part of rollback. Preserve
failure, reconciliation, `submit_unknown`, and lease evidence first. Query only
deterministic owned client IDs under the normal incident procedure; never issue
an account-wide cancellation or liquidation.

1. Explicitly disable and stop the AAB4 units on the destination host.
2. Verify no `aab4-*` process owns a writer lease and the service account has no
   remaining unit process.
3. Remove only the reviewed unit files and run `systemctl daemon-reload`.
4. Keep `/var/lib/aab4` and `/etc/aab4/paper.env` private and untouched until a
   separately approved retention/rotation decision.
5. A future re-enable starts from a fresh normal preflight and reconciliation;
   a stopped Linux service must never resurrect an expired Windows session.

No gate, risk limit, quote-age bound, ownership rule, or paper-only lock is
weakened by this migration package. No strategy-performance or edge claim is
made.
