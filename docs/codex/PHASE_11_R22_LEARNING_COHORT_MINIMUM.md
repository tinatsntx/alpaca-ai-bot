# Phase 11 — r22: unblock the nightly learning loop (3-of-4 capture cohort)

Work order. Read `docs/codex/MASTER_BRIEF.md`, `AGENTS.md`, and the Phase 7–10
work orders first. Operator-authorized 2026-08-18 after confirming the nightly
evolution loop has **never once executed** since it was built.

## The finding (evidence-verified 2026-08-18)

The nightly learning loop has produced zero candidates and zero promotions for
its entire existence. Not a crash — a silent, permanent skip.

`runtime/evolution/latest.json` after the 2026-08-17 nightly run:

```json
{
  "status": "SKIPPED_SAFE",
  "reason_code": "VERIFIED_LIBRARY_ONLY_FIXTURES_INSUFFICIENT_OR_INVALID",
  "capture_incomplete": true,
  "missing_symbols": ["DIA"],
  "library_fixture_count": 0,
  "library_complete_session_count": 0,
  "automatic_promotion": false,
  "top_candidate_genome_ids": []
}
```

Every `runtime/autonomy/logs/nightly-*.log` back to 2026-07-27 reports
`reason_code: FOUR_SYMBOL_CAPTURE_INCOMPLETE`, `status: DUE_WORK_PERSISTED`.

### Root cause chain

1. `alpaca_bot/automated_research.py::FIXED_RESEARCH_UNIVERSE` is
   `("SPY", "QQQ", "IWM", "DIA")` and completeness requires **all four**:
   `complete = not missing_symbols`.
2. `complete_session_fixture_inventory` likewise admits a session block only
   when `len(items) == len(expected_symbols)` and the symbol set matches exactly.
3. DIA cannot satisfy the fixed bar-gap bounds on the IEX feed.
   `runtime/research/latest_capture.json` shows
   `reason_code: CAPTURE_NORMALIZATION_TOTAL_BOUND_EXCEEDED`,
   `status: FAILED_SAFE`, `symbol: DIA` — i.e. provider bar absences exceed
   `MAX_TOTAL_IMPUTED_BARS = 120` (`alpaca_bot/bar_gap_policy.py`) out of a
   390-minute session. DIA is too thinly traded on IEX (~2–3% of consolidated
   volume) to reconstruct a full session. **This is structural, not flaky — it
   will never pass.**
4. Capture never completes → the verified fixture library stays empty →
   evolution skips → no genomes, no promotions, **no approvals**.

### Why this also costs live trading days

The nightly replay is the mechanism that should exercise the entry path offline
and surface defects overnight. With an empty library, defects can only surface
in live sessions — one per day, each costing a full session because the runtime
fails closed and then serves a calendar-gated cooldown. The 2026-08-17 dispatch
incident cost $0 and placed zero orders, yet burned two trading days. Fixing
this loop is the highest-leverage remaining work in the system.

## The fix (operator-chosen: require 3 of 4, record the gaps)

The operator explicitly chose graceful degradation over the alternatives
(dropping DIA outright, loosening the bar-gap bound, or paying for SIP). Do
**not** raise `MAX_TOTAL_IMPUTED_BARS`: >30% imputed bars would train the
evolution engine on invented prices.

In `alpaca_bot/automated_research.py`:

1. Add `MINIMUM_RESEARCH_COHORT_SYMBOLS = 3` beside `FIXED_RESEARCH_UNIVERSE`.
2. `complete_session_fixture_inventory` — admit a session block when its
   fixtures are duplicate-free, drawn from `FIXED_RESEARCH_UNIVERSE`, and number
   at least `MINIMUM_RESEARCH_COHORT_SYMBOLS`:

   ```python
   complete_dates = set()
   for session_date, items in by_session.items():
       symbols = {item.symbol for item in items}
       if (
           len(items) == len(symbols)
           and symbols <= expected_symbols
           and len(symbols) >= MINIMUM_RESEARCH_COHORT_SYMBOLS
       ):
           complete_dates.add(session_date)
   ```

3. The completeness gate becomes a cohort-minimum test:

   ```python
   complete = (
       len(FIXED_RESEARCH_UNIVERSE) - len(missing_symbols)
       >= MINIMUM_RESEARCH_COHORT_SYMBOLS
   )
   ```

4. Record the rule in the capture evidence payload alongside the existing
   `missing_symbols` / `target_complete` keys (the payload is free-form inside a
   fixed envelope, so this is additive):
   `cohort_minimum_symbols` and `captured_symbol_count`.

This change was authored and verified locally on 2026-08-18: `ruff` clean, and
`tests/test_automated_research.py` green with new coverage. It was then reverted
**only** because landing it requires the sealed revision below.

## Why this needs r22 — the actual blocker

`alpaca_bot/automated_research.py` is byte-sealed. Its live authority is the
`companion_bindings` row in **r17**
(`artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260812_r17.json`):

```json
{
  "path": "alpaca_bot/automated_research.py",
  "prior_length_bytes": 118768,
  "prior_sha256": "a9dc09a27a39812be27ce8106c8ae85058edbc78a192d316b7f4bc6a18361920",
  "effective_length_bytes": 129709,
  "effective_sha256": "8485e2487b7ad33d64caf943835bc2b2c90d354017521bc64213371dda973167",
  "scope": "HUMAN_AUTHORIZED_FIX_COMPANION"
}
```

`git log` shows r17–r20 each have exactly one commit: authored once, never
modified. Only r21 (the head) is carried forward. **Editing r17's row would
rewrite the audit ledger and must not be done.**

The supersession mechanism cannot currently reach r17 either. In
`autonomy_runtime.py`, each revision loader initialises
`observed_companions: dict[str, Mapping[str, object]] = {}` (lines ~5758, ~6728,
~7094) and populates it **only from that revision's own companion rows** before
threading it to its predecessor. A supersession injected at r21 is therefore
dropped at r20 and never arrives at r17. `alpaca_bot/timestamp_diagnostics.py`
worked only because r21 supersedes an **r18 `new_source_bindings`** entry through
the separate `successor_new_source_bindings` map, which r21's loader validates by
reading r18's artifact directly.

So exactly one of these is required:

- **(A) Author r22** binding `automated_research.py` at its new bytes, with
  `prior_*` equal to r17's effective values above, plus the machinery that lets
  r17's loader see it as superseded; or
- **(B) Extend companion threading** so an unmatched supersession entry
  propagates down through r18/r19/r20 to r17 instead of being dropped, then
  carry the new row in r21.

(A) is preferred: it matches how every prior revision was authored and leaves the
existing verifiers untouched. Note `tools/build_runtime_source_successor.py`
cannot be reused as-is — its `OUTPUT_PATH`, `R20_*`, and `PAPER_R1_*` values are
hardcoded to r21, and its `PAPER_R1_*` pins are now stale (see below).

## Current chain values (2026-08-18, commit `ecd7cd1`)

| Record | Length | sha256 |
|---|---|---|
| `alpaca_bot/automated_research.py` (pre-fix) | 129,709 | `8485e2487b7ad33d64caf943835bc2b2c90d354017521bc64213371dda973167` |
| r17 artifact bytes | 6,485 | `79617304d56c5beb5f8e9ce71d12126e2cb5f2030e94a8ce7d9d4a99567a8d5a` |
| r17 integrity content | — | `2fbf7249750e8a69df966be7af0e96950d9ac1a548f55144fc88ada6fb8be982` |
| r21 artifact bytes (head) | 15,290 | `b80aac63b083490bc62f064cdadd709f11e1d05fbf40e6da2c998cb3086af7e7` |
| r21 integrity content | — | `3f82a61c718292d5454fc0c69e66538be6b67c731b958754655931ea84413edd` |

Phase 10 re-sealed the paper-execution authority r1 and the r21 head on
2026-08-18. `PINNED_PAPER_EXECUTION_AUTHORITY_BYTE_SHA256` is now
`e79cacf755a345581eeacdcc17a1ab5b30b4c530024a8e3109070584732a5094` and the
authority artifact is 7,680 bytes — the builder tool's `PAPER_R1_LENGTH = 7_679`
and `PAPER_R1_BYTE_SHA256` are stale and must be refreshed in any new builder.

## Sealing rules (learned the hard way)

- Amendment artifacts are **single-line canonical JSON**:
  `json.dumps(doc, sort_keys=True, separators=(",", ":"), ensure_ascii=False)`
  plus a trailing newline, LF only. The file bytes *are* the canonical form —
  never reflow with `indent`.
- `integrity.content_sha256` is sha256 over that canonicalisation of the
  document minus its top-level `integrity`; also set
  `content_address = "sha256:" + digest`.
- Only the head of a file's lineage tracks current bytes. **Never** rewrite
  historical revision rows.
- Verifiers pin artifact byte lengths as literals (e.g. the paper authority's
  `7_680`); a one-byte size change breaks them.
- `artifacts/**` is gitignored — `git add -f` every new artifact.

## Verification

Full offline suite with `AAB4_CI_OFFLINE=true` (redirect output and check the
real exit code — piping to `tail` masks it), static guard, pinned ruff and
pyright, deterministic replay, amendment-chain binding tests,
`python tools\verify_release.py`, and a loader probe:
`load_frozen_strategy_manifest_binding(repository_root=Path('.'))`.

New tests must cover:

- a session block with 3 of 4 cohort symbols is admitted to the library;
- the full 4-symbol block is still admitted;
- a 2-symbol block is still rejected;
- a symbol outside `FIXED_RESEARCH_UNIVERSE` is rejected even when the count
  would otherwise pass;
- `prepare("nightly", ...)` **succeeds** with one symbol failing capture, and the
  evidence records `missing_symbols`, `captured_symbol_count`, and
  `cohort_minimum_symbols` (this replaces the current
  `test_nightly_captures_all_four_symbols_and_records_failure` expectation that
  one missing symbol raises `ResearchInputsUnavailable`);
- two failing symbols still raise `FOUR_SYMBOL_CAPTURE_INCOMPLETE`;
- the r22 chain verifies, and r17's row is unmodified on disk.

Note `tests/test_automated_research.py::_CaptureInvoker` accepts a single
`fail_symbol`; it needs a multi-symbol variant for the two-gap case. Fixtures
built by hand must use unique `fixture_sha256`/`manifest_sha256` values and
`automated_research._strategy_contract_sha256()`, or `_fixture_inventory` raises
`duplicate immutable fixture hash` / `mixed fixture strategies are forbidden`.

## Constraints

Unchanged from `AGENTS.md`: paper endpoint only, long-only, no live mode, no new
broker construction site, `NO_TRADE` fail-closed, no secrets or provider payloads
in logs or artifacts. Do not widen `MAX_TOTAL_IMPUTED_BARS`, do not alter
`FIXED_RESEARCH_UNIVERSE`, and do not change any risk limit or admission
criterion. The capture must keep using the existing fixed-origin GET-only
adapters.

## After it lands

Confirm the loop actually runs — do not assume it. The next nightly
(`runtime/autonomy/logs/nightly-*.log`) must stop reporting
`FOUR_SYMBOL_CAPTURE_INCOMPLETE`, and `runtime/evolution/latest.json` must show a
non-zero `library_fixture_count` with a status other than `SKIPPED_SAFE`. Record
the DIA capture limitation in the brain failure ledger so the system carries the
lesson that one sparse cohort symbol once stranded the entire learning loop.
