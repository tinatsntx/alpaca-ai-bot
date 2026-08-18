# Phase 11 handoff prompt (paste into a fresh agent session)

Everything below the line is self-contained. Paste it as the opening message.

---

You are working in a heavily governance-sealed, **paper-only** autonomous trading
repository at `C:\Users\mstin\code\alpaca_ai_bot` (Windows, git branch `main`,
currently at commit `f432bbe`). Read
`docs/codex/PHASE_11_R22_LEARNING_COHORT_MINIMUM.md` first — it is the full work
order and contains details this prompt summarises. Also read `AGENTS.md` and
`docs/codex/MASTER_BRIEF.md` if present.

## Environment

- Python: use the pinned venv only — `.venv/Scripts/python.exe`. Do not create a
  new environment or install packages.
- Run the offline suite as: `AAB4_CI_OFFLINE=true .venv/Scripts/python.exe -m unittest discover -s tests`
  **Redirect output to a file and echo the exit code.** Piping to `tail`/`head`
  masks the real exit status and will make a failing suite look green.
- The full suite takes roughly 10–15 minutes and ends with `OK (skipped=11)` plus
  a `VERIFY_RELEASE_PASSED checks=2/2` line. 11 skips are normal (network-gated).
- Lint: `.venv/Scripts/python.exe -m ruff check alpaca_bot tests tools`
- Static guard: `.venv/Scripts/python.exe -m alpaca_bot.static_guard` → must print
  `STATIC_GUARD_PASSED`.
- Chain probe: `load_frozen_strategy_manifest_binding(repository_root=Path('.'))`
  from `alpaca_bot.autonomy_runtime` must not raise.
- Files must be **LF only**. CRLF breaks the byte-hash seals.
- `artifacts/**` is gitignored — use `git add -f` for any new artifact file.

## Hard safety constraints (do not violate)

Paper endpoint only; live money is `STRUCTURALLY_FORBIDDEN`; long-only; no new
broker construction site; `NO_TRADE` fail-closed; no secrets or provider payloads
in logs or artifacts; `.env` and `x application.txt` are excluded from all hashing
and artifacts. Do not place any order. Do not change any risk limit, admission
criterion, `FIXED_RESEARCH_UNIVERSE`, or `MAX_TOTAL_IMPUTED_BARS`.

## The problem

The nightly learning/evolution loop has **never executed once**. Every run since
at least 2026-07-27 logs `reason_code: FOUR_SYMBOL_CAPTURE_INCOMPLETE`, and
`runtime/evolution/latest.json` shows `status: SKIPPED_SAFE`,
`library_fixture_count: 0`, `top_candidate_genome_ids: []`.

Cause: the research capture requires all four cohort symbols
(`SPY, QQQ, IWM, DIA`). DIA cannot be reconstructed on the free IEX feed —
`runtime/research/latest_capture.json` reports
`CAPTURE_NORMALIZATION_TOTAL_BOUND_EXCEEDED` because provider bar absences exceed
`MAX_TOTAL_IMPUTED_BARS = 120` of a 390-minute session. DIA is too thinly traded
on IEX for this ever to pass. So: no capture → empty fixture library → evolution
skips → zero promotions, zero approvals.

## The approved fix (operator-chosen: require 3 of 4, record the gaps)

Do **not** raise the bar-gap bound (that would train on >30% invented prices), do
not drop DIA from the universe, do not switch feeds.

This exact change was already authored and verified locally (ruff clean,
`tests/test_automated_research.py` green), then reverted because it cannot land
without a new sealed revision. Reapply it in
`alpaca_bot/automated_research.py`:

1. Beside `FIXED_RESEARCH_UNIVERSE = ("SPY", "QQQ", "IWM", "DIA")` add:

```python
# A session block is usable once this many cohort symbols captured cleanly.
# DIA is too thinly traded on IEX to reconstruct every session inside the
# fixed bar-gap bounds, and requiring all four meant one sparse symbol kept
# the entire library empty and skipped every nightly evolution run.  Missing
# symbols stay recorded in the capture evidence rather than being imputed.
MINIMUM_RESEARCH_COHORT_SYMBOLS = 3
```

2. In `complete_session_fixture_inventory`, replace the exact-match block:

```python
    complete_dates = {
        session_date
        for session_date, items in by_session.items()
        if len(items) == len(expected_symbols)
        and {item.symbol for item in items} == expected_symbols
    }
```

with:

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

3. Replace the completeness gate (inside `_acquire_latest_prior_session`):

```python
            complete = not missing_symbols
            if complete:
```

with:

```python
            complete = (
                len(FIXED_RESEARCH_UNIVERSE) - len(missing_symbols)
                >= MINIMUM_RESEARCH_COHORT_SYMBOLS
            )
            if complete:
```

4. In the capture-evidence payload, after
   `"missing_symbols": list(missing_symbols),` and `"target_complete": complete,`
   add (the payload is free-form inside a fixed envelope, so this is additive):

```python
                "cohort_minimum_symbols": MINIMUM_RESEARCH_COHORT_SYMBOLS,
                "captured_symbol_count": (
                    len(FIXED_RESEARCH_UNIVERSE) - len(missing_symbols)
                ),
```

## The real work: the seal (this is the hard part)

`alpaca_bot/automated_research.py` is byte-sealed. Its live authority is the
`companion_bindings` row in **r17**,
`artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260812_r17.json`:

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

**Do not edit that row.** `git log` proves r17–r20 have exactly one commit each —
authored once, never modified. Only r21 (the head) is carried forward. Rewriting
a historical row falsifies the audit ledger.

The blocker: in `alpaca_bot/autonomy_runtime.py`, each revision loader
initialises `observed_companions: dict[str, Mapping[str, object]] = {}` (around
lines 5758, 6728, 7094) and fills it **only from that revision's own companion
rows** before threading it to its predecessor via
`successor_companion_bindings`. So a supersession entry added at the head is
dropped at r20 and never reaches r17, four levels down.
`alpaca_bot/timestamp_diagnostics.py` only works because r21 supersedes an **r18
`new_source_bindings`** entry through the separate `successor_new_source_bindings`
map, which r21's loader validates by reading r18's artifact directly.

Choose one:

- **(A) Author r22** — preferred. A new amendment artifact binding
  `automated_research.py` at its new bytes, with `prior_*` exactly equal to r17's
  effective values above, plus the loader machinery so r17 sees it superseded.
  Follow the structure of `_load_source_binding_amendment` (the r21 head verifier,
  around line 7785) and the r16–r20 loaders. Expect a new builder tool plus a new
  verifier; the prior revisions are each ~400–640 lines of exact assertions.
  `tools/build_runtime_source_successor.py` **cannot be reused as-is**: its
  `OUTPUT_PATH`, `R20_*`, and `PAPER_R1_*` constants are hardcoded to r21, it is
  pinned to a stale `BASELINE_COMMIT`/`BASELINE_TREE` and refuses to run on a
  modified tree, and its `PAPER_R1_LENGTH = 7_679` / `PAPER_R1_BYTE_SHA256` are
  now stale (the authority artifact is 7,680 bytes with byte sha
  `e79cacf755a345581eeacdcc17a1ab5b30b4c530024a8e3109070584732a5094`).

- **(B) Extend companion threading** so an unmatched supersession entry
  propagates down through r18/r19/r20 to r17 instead of being dropped, then carry
  the new row in r21's `new_source_successor_bindings` (which already has one
  entry, validated against `PINNED_R21_TIMESTAMP_SUCCESSOR_BINDING`, with a
  hardcoded `len(...) != 1` check you would need to generalise).

## Sealing mechanics (these cost real time to rediscover)

- Amendment artifacts are **single-line canonical JSON**:
  `json.dumps(doc, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)`
  plus a trailing `\n`. The file bytes *are* the canonical form — never reflow
  with `indent`, it changes the byte hash and breaks length pins.
- `integrity.content_sha256` = sha256 of that canonicalisation over the document
  **minus** its top-level `integrity` key. Also set
  `integrity.content_address = "sha256:" + digest`.
- Verifiers pin artifact byte lengths as literals in `autonomy_runtime.py` (e.g.
  the paper authority's `7_680` near line 7350). A one-byte size change — such as
  a length field going from 5 to 6 digits — breaks them and must be updated.
- Only the head of a given file's lineage tracks current bytes. Never blanket-
  reseal; update the specific record a verifier names in its error message.
- Editing `autonomy_runtime.py` changes its own bytes, and r21 binds it — so
  refresh r21's `replacements` row for `alpaca_bot/autonomy_runtime.py` **last**,
  after all other edits are final.

## Required test coverage

In `tests/test_automated_research.py`:

- a session block with 3 of 4 cohort symbols is admitted to the library;
- the full 4-symbol block is still admitted;
- a 2-symbol block is still rejected;
- a symbol outside `FIXED_RESEARCH_UNIVERSE` is rejected even when the count
  would otherwise pass;
- `prepare("nightly", ...)` **succeeds** with one symbol failing capture, and the
  evidence records `missing_symbols`, `captured_symbol_count`, and
  `cohort_minimum_symbols`. This **replaces** the current expectation in
  `test_nightly_captures_all_four_symbols_and_records_failure`, which asserts one
  missing symbol raises `ResearchInputsUnavailable` — that assertion is now wrong
  by design and must be updated, not deleted;
- two failing symbols still raise `FOUR_SYMBOL_CAPTURE_INCOMPLETE`;
- r17's artifact is byte-identical on disk to its committed version.

Gotchas when hand-building fixtures: `_CaptureInvoker` accepts a single
`fail_symbol` and needs a multi-symbol variant for the two-gap case. Hand-built
`VerifiedFixture` objects need unique `fixture_sha256`/`manifest_sha256` values
and must use `automated_research._strategy_contract_sha256()`, or
`_fixture_inventory` raises `duplicate immutable fixture hash` /
`mixed fixture strategies are forbidden`.

## Reporting rules

- **Verify, do not predict.** Do not claim the suite is green without having run
  it and seen the real exit code. If you cannot run the pinned venv, say so
  plainly and stop rather than asserting success.
- If you cannot complete the seal safely, leave the working tree clean
  (`git checkout --` your changes), confirm the chain probe still passes, and
  report exactly what remains. A clean revert is strictly better than a
  half-sealed chain.
- Commit to `main` (no PRs). End commit messages with the project's
  `Co-Authored-By` trailer convention.
- After landing, confirm the loop actually runs: the next
  `runtime/autonomy/logs/nightly-*.log` must stop reporting
  `FOUR_SYMBOL_CAPTURE_INCOMPLETE`, and `runtime/evolution/latest.json` must show
  a non-zero `library_fixture_count` and a status other than `SKIPPED_SAFE`.

## Context you should not undo

Commits `802cb19`, `94145d7`, `9e15620`, and `ecd7cd1` (2026-08-18) fixed a
dispatch quote-staleness race, parallelised the five pre-submit broker reads, and
wired a missing freeze-clear into the production recovery path. Those are correct
and verified — do not revert them. The bot is currently in
`SAFE_DISABLED_STATE` recovering from a 2026-08-17 incident and is expected to
return to `READ_ONLY_PREFLIGHT` automatically after the 2026-08-18 close.
