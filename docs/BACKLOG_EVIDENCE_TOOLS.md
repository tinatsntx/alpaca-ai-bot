# Backlog evidence tools

These offline tools make the Phase 4 backlog evidence reviewable. They do not
run against provider services, create broker clients, grant order authority,
close a backlog item, or establish strategy edge. Synthetic fixtures prove
mechanics only.

## Fixture input manifest

`fixture_input_manifest_v1` replaces an oversized Windows fixture argv with
one content-addressed JSON input. Its exact fields are:

```json
{
  "schema_version": "fixture_input_manifest_v1",
  "manifest_sha256": "<SHA-256 of canonical schema_version plus entries>",
  "entries": [
    {
      "path": "<absolute or manifest-relative fixture path>",
      "sha256": "<SHA-256 of exact fixture bytes>",
      "size_bytes": 123
    }
  ]
}
```

The loader verifies the exact canonical manifest and every entry's size and
SHA-256 before returning any path for fixture parsing. One failure rejects the
whole input. `--fixture` and `--fixture-manifest` are mutually exclusive.
Automated Nightly/Weekly transport retains argv for the existing bounded case
and publishes a manifest when the list exceeds 240 fixtures or the fixed
24,000-character Windows argv envelope.

Generate and use a manifest:

```powershell
.\.venv\Scripts\python.exe tools\build_fixture_manifest.py `
  --fixture-root C:\path\to\verified-fixtures `
  --output C:\path\to\fixture-input-manifest.json

.\.venv\Scripts\python.exe -m alpaca_bot.cli research `
  --fixture-manifest C:\path\to\fixture-input-manifest.json `
  --ledger C:\path\to\ledger.jsonl `
  --output-root C:\path\to\research-output
```

The manifest is transport evidence, not promotion-grade data evidence.

## Clock-skew status

`alpaca_bot.clock_skew_monitor` reads already-captured local evidence only. It
reports maximum and p95 absolute skew plus breaches among the last ten
observations against the unchanged five-second bound. Missing, malformed, or
unreadable evidence is `UNKNOWN`; it is never rendered as healthy. The compact
status monitor includes the projection in its loopback detail output.

Publish the reviewable status artifact from a runtime copy:

```powershell
.\.venv\Scripts\python.exe -m alpaca_bot.clock_skew_monitor `
  --state-root C:\path\to\runtime-copy `
  --output-root C:\path\to\review\clock-skew
```

## Soak evidence

After making a manual copy of the live runtime, assemble worker/watchdog and
hybrid-stream evidence from that copy:

```powershell
.\.venv\Scripts\python.exe tools\soak_report.py `
  --state-root C:\path\to\runtime-copy `
  --output C:\path\to\review\soak-evidence.json
```

The recorder reads the scheduler database in query-only mode, verifies
content-addressed session receipts and hybrid-health pointers, and records
missing evidence explicitly. Its provenance remains
`EVIDENCE_PENDING_OPERATOR_RUN`, and backlog items #3 and #4 always remain
unsatisfied pending operator review.

## Runtime path audit

The default command is report-only:

```powershell
.\.venv\Scripts\python.exe tools\runtime_path_audit.py `
  --state-root C:\path\to\runtime-copy
```

It detects nested duplicate state directories, sibling `core.db` /
`core.sqlite3` stores, and Windows path-spelling divergence. Reports include
exact paths and content hashes.

Repair is a separate, manual-only command. It requires an actual prior backup
and moves losers into a timestamped `quarantine` directory; it never deletes:

```powershell
.\.venv\Scripts\python.exe tools\runtime_path_audit.py `
  --state-root C:\path\to\runtime-copy `
  --repair `
  --acknowledge-manual-backup-taken
```

If copies differ, add an exact `--keep C:\path\to\chosen-copy` for every
differing pair. Review the report and quarantine before any operator decides
whether separate cleanup is appropriate. No scheduled phase invokes repair.
