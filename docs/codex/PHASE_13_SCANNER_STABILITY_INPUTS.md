# Phase 13 scanner stability input contract

This is an offline operator workflow. It has no broker client, order, GitHub,
source-update, or scheduler authority. Fixture tests prove mechanics only.
The scanner uses this verifier in addition to its other admission gates.
The older ETF summary producer and its consumers are unchanged.

Run only after retaining five actual terminal ETF sessions and a controlled
Render interruption/reconciliation chain. Missing evidence is a precise
`SCANNER_STABILITY_*` rejection; it is never a passed summary flag.

## Inputs and custody

Use the same private state root that contains `autonomy/session_engine.sqlite3`,
`autonomy/phase_work.sqlite3`, `core.sqlite3`, and immutable
`autonomy/session_evidence/` files. The builder opens the databases read-only.
Retain the actual databases and all receipt ancestry. Copying five receipt
JSON files alone is insufficient. Never substitute test fixtures or a database
assembled from claimed results for observed runtime evidence.

Place canonical JSON inputs under these fixed directories:

* `research/scanner-stability-inputs/calendar/<byte-sha256>.json`
* `research/scanner-stability-inputs/replay/<byte-sha256>.json`
* `research/scanner-stability-inputs/request/<byte-sha256>.json`

Each file is UTF-8 `alpaca_bot.data.canonical_json(document)` followed by one
newline. Its filename is SHA-256 of those exact bytes, including the newline.
Use exclusive creation and compare existing bytes on reuse. A local operator
can stage an already constructed, reviewed document with:

```python
import hashlib
from pathlib import Path
from alpaca_bot.data import canonical_json

def retain_input(state_root: Path, kind: str, document: object) -> str:
    if kind not in {"calendar", "replay", "request"}:
        raise ValueError("unsupported scanner input kind")
    raw = (canonical_json(document) + "\n").encode("utf-8")
    digest = hashlib.sha256(raw).hexdigest()
    target = state_root / "research/scanner-stability-inputs" / kind / (digest + ".json")
    target.parent.mkdir(parents=True, exist_ok=True)
    if target.exists():
        if target.read_bytes() != raw:
            raise ValueError("immutable input differs")
    else:
        with target.open("xb") as stream:
            stream.write(raw)
    return digest
```

## Official calendar

The calendar document contains exactly `calendar_name`, `calendar_version`,
`source`, `covered_dates`, and `sessions`: the material used by
`OfficialSessionCalendar.checksum`. Use the actual first session's Alpaca XNYS
calendar, including every covered date and closed day in its original request
range. `sessions` contains the canonical `MarketSession` records. The adapter's
source is `alpaca_paper_v2_calendar`; its version is derived from the official
request range and date/open/close response. Do not substitute a weekday list.

The first terminal receipt's database-anchored `calendar_sha256` must equal the
reconstructed calendar checksum. Normal session startup requests its session
date through the fixed calendar lookahead, which can cover the following five
sessions. If the original full snapshot was not retained, the operator must
recover that exact official response using the existing GET-only calendar
adapter and original range, reconstruct the same `OfficialSessionCalendar`,
and verify its checksum. A later calendar with a different range/version fails.

## Replay inputs

For each session retain four schema-v2 `fixture_io` replay documents, one each
for SPY, QQQ, IWM, DIA. These are conversions of actual retained events, not
synthetic market data. The native loader intentionally accepts one symbol per
document. Keep the original run ID, session metadata, event ID, sequence,
availability timestamp, prices, quantities, and causal feature identities.
Use the exact existing registered configuration selected by the authenticated
terminal receipt strategy version (`FROZEN_V1` or `REGISTERED_V1R2`), retaining
the full frozen four-ETF strategy universe even though each replay contains
one active symbol. Use the existing `severe` cost scenario. Do not tune strategy
or costs or replay a V1R2 receipt using the older V1 gates.

Reconstruct bar records from the declared compact bar-buffer database and its
immutable delta ancestry. Obtain quotes and causal features from the exact
linked native evidence envelopes. The verifier checks native evidence and SQL
anchors first, then requires the union of all four decoded market-record hashes
to equal the retained source hashes. It runs each actual `ReplayEngine` twice
and compares results. Missing events, edited inputs, different run IDs, changed
session metadata, or missing symbols reject. The existing replay decoder does
not represent every imputed/replaced-bar record shape; a session whose retained
records cannot round-trip through that decoder remains
`REPLAY_MARKET_LINEAGE_INCOMPLETE`. Do not relabel imputed observations.

## Historical operations and restart

Each session needs an actual successful native `startup_reconciliation` audit
for that run, at or before the terminal receipt and within five minutes of it,
showing matched account and zero broker positions/open orders. Native
`Reconciler.startup_reconcile` produces this audit after GET-only reconciliation.
The verifier authenticates its native audit event ID and binds the retained
audit/intent/order-event rows into the proof, explicitly labeled
`TERMINAL_ADJACENT`. It also checks the three sparse native failure/fence-loss
evidence directories for those exact run IDs across earlier invocations; a
recovered final receipt cannot erase a retained prior incident. The shared
45-second verification budget applies; normal historical market files and
terminal receipt volumes are not scanned or subject to pruning. It rejects recorded incidents,
unresolved intents, partial entries, duplicate entries, broken order history,
and order events later than the terminal receipt. An entered symbol also needs
its linked native completed canary lifecycle with zero owned quantity.

A normal `NO_TRADE` receipt does not itself record final broker flatness. If no
terminal-adjacent reconciliation was retained, that historical session remains
`HISTORICAL_FLAT_RECONCILIATION_MISSING`. A new observation cannot backdate that
proof. The smallest prerequisite is retaining the existing GET-only native
reconciliation result during a future qualifying session before its terminal
receipt. The verifier does not manufacture that result or alter the session
engine to produce one.

The supported restart evidence is the existing Render no-exposure recovery
route: immutable interruption receipt, native trusted watchdog phase receipt in
the phase-work database, immutable `render_shutdown_no_exposure` proof, and
`no-exposure-recovery-<sha256>.json`. Exact cross-hashes, producer/policy/strategy,
ordered times, unchanged zero candidate decisions, and zero broker mutations
are checked. The interruption must occur no earlier than the first qualifying
session. This route proves a controlled restart without exposure; it is not a
claim that a position-bearing restart drill occurred. Missing or other restart
categories remain rejected until their actual native evidence is supported.

## Build and verify

The request has exactly these four keys:

```json
{
  "calendar_sha256": "<calendar file byte hash>",
  "session_receipt_sha256s": ["<five distinct native terminal receipt hashes, in date order>"],
  "replay_fixture_sha256s": [
    {"SPY": "<hash>", "QQQ": "<hash>", "IWM": "<hash>", "DIA": "<hash>"}
  ],
  "restart_recovery_sha256": "<native Render recovery receipt hash>"
}
```

The two arrays must each contain five entries; the replay map example above
shows one entry only. All hashes are 64 lowercase hexadecimal characters.

```text
python -m alpaca_bot.scanner_stability --state-root <private-state-root> --request-sha256 <request-file-byte-sha256>
```

On success the builder writes an immutable scanner-only proof and atomically
updates `research/scanner-stability/latest-passed.json`. Every runtime read
rederives all inputs rather than trusting that pointer or the proof's status.
This publication does not establish scanner operational acceptance: five actual
official scanner sessions and the other Phase 13 acceptance criteria remain
separate requirements in the phase work order.
