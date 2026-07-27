# PHASE 3 — Evidence & advancement wiring

Read `docs/codex/MASTER_BRIEF.md` first. Its rules apply throughout. This is the highest-value
phase of the program — and the one where honesty rules matter most.

## Objective

Build the missing link between "the bot runs" and "the bot can advance": a fail-closed pipeline
that assembles real durable session evidence into the input of the frozen Autonomy Ladder V1
evaluator, evaluates it, and emits immutable receipts — plus the machine-evidence authority that
the adaptive-governance engine was designed to accept but never received.

The ladder policy itself, its gates, and its thresholds are FROZEN. You are building the
plumbing that feeds it, never the policy.

## Context

- `alpaca_bot/autonomy_ladder.py` (FROZEN — read-only for you): `evaluate_autonomy_ladder()` at
  `:3701` takes `LadderEvidence` (`:957`) and returns a `TransitionReceipt` (`:1661`) with
  receipt-chain continuity (`_continuity_failures`, `:3360`; `ContinuityMode.TRUSTED_GENESIS`
  or `VERIFIED_PRIOR_RECEIPT`). Gate structure: `_historical_failures` (`:2064`),
  `_shadow_failures` (`:2195`), `_paper_canary_failures` (`:2277`),
  `_paper_eligibility_failures` (`:2328`). Study the evidence dataclass and its validation
  before writing anything.
- Durable session evidence lives (in the LIVE runtime, absent here) under
  `runtime/autonomy/session_evidence/<record_type>/`, schema
  `autonomous_paper_session_evidence_v1` (written by `alpaca_bot/autonomous_session.py:1211`,
  verified by `alpaca_bot/autonomy_runtime.py:1239-1282`). Record types include: `bar_batch`,
  `canary_result`, `candidate_lock`, `decision`, `percentage_risk_decision`,
  `risk_budget_snapshot`, `session_receipt`, `symbol_data_no_trade`, `trade_updates`.
- Nightly/weekly research hooks live in UNPINNED `alpaca_bot/automated_research.py`
  (`FOUR_SYMBOL_CAPTURE_INCOMPLETE` at `:2277-2286`, `WEEKLY_EXACT_DATASET_STALE` at `:1809`).
- `alpaca_bot/adaptive_governance.py` currently reports
  `machine_evidence_authority: NOT_CONFIGURED_FAIL_CLOSED` and
  `automatic_advancement: HELD_SHADOW_ONLY` because **no verifier object is ever injected**
  (see `alpaca_bot/autonomy_runtime.py:2119-2123` for the design intent — read-only). The
  engine performs journal verification and stale-evidence demotion; promotion is structurally
  impossible until a machine-evidence authority exists.
- CLI composition root: `alpaca_bot/cli.py` (unpinned; 25 subcommands; follow its existing
  subcommand registration pattern and `--state-root` convention).
- Evidence-honesty rule (AGENTS.md): synthetic fixtures prove mechanics only.

## Tasks (in order)

1. **`alpaca_bot/ladder_evidence.py`** (new, pure, no network, no broker imports — mirror the
   purity discipline of `autonomy_ladder.py` itself):
   - A fail-closed assembler that reads durable session-evidence artifacts from an
     `--evidence-root` directory tree (the `session_evidence` layout above) and maps them into
     the `LadderEvidence` structure `evaluate_autonomy_ladder()` requires.
   - Every artifact read is content-verified (schema fields present, SHA-256 recorded); every
     count (clean sessions, closed trades, NO_TRADE sessions, integrity violations) is derived
     from artifacts, never estimated.
   - Missing, partial, ambiguous, or schema-mismatched artifacts produce an explicit
     `AssemblyResult` of `INSUFFICIENT_EVIDENCE` with per-field reasons — NEVER a fabricated or
     defaulted evidence field. It must be impossible to assemble a promotion-capable evidence
     object from incomplete inputs.
   - Receipt-chain continuity: the assembler locates the prior `TransitionReceipt` (if any) in
     the receipts output directory and threads it per the frozen continuity rules; first-ever
     evaluation uses `TRUSTED_GENESIS` exactly as the frozen module defines it.
2. **CLI verb `ladder-evaluate`** in `alpaca_bot/cli.py`:
   `ladder-evaluate --evidence-root <path> [--receipts-root <path>] [--dry-run]`.
   Deterministic (injected clock per repo convention); `--dry-run` prints the assembly result
   and would-be decision without persisting; a real run persists an immutable, content-addressed
   evaluation receipt JSON (assembly result + full `TransitionReceipt` + input SHA-256s) under
   the receipts root. Same inputs → byte-identical receipt (minus nothing — timestamps come from
   the injected clock; document how the operator supplies it).
3. **Nightly hook** in `automated_research.py`: after existing nightly work completes (including
   the `FOUR_SYMBOL_CAPTURE_INCOMPLETE` early-stop path), run ladder assembly+evaluation in
   report-only mode against the state root's evidence and append the receipt. The hook must
   NEVER alter existing nightly verdicts, statuses, or reason codes — it only adds a receipt.
   Until real evidence accumulates the honest receipt is `INSUFFICIENT_EVIDENCE`/HELD — that is
   the correct output, not a failure.
4. **Machine-evidence authority** for `adaptive_governance.py`:
   - Implement the injectable verifier the engine was designed for: deterministic,
     content-addressed re-verification of governance evidence (recompute SHA-256s against the
     journal's recorded lineage; reject on any mismatch, staleness, or gap).
   - The DEFAULT configuration remains exactly `NOT_CONFIGURED_FAIL_CLOSED` — constructing the
     runtime without explicit configuration must behave byte-for-byte as today.
   - Enabling the authority requires an explicit operator acknowledgment artifact (follow the
     repo's existing acknowledgment pattern, e.g. the bootstrap acknowledgment in
     `alpaca_bot/autonomy.py:28-30`): a typed, exact-string, content-addressed JSON the operator
     must author. No acknowledgment → authority absent.
   - Even with the authority configured, `automatic_advancement` stays `HELD_SHADOW_ONLY` in
     this phase. You are building the verification capability, not flipping any switch.
   - If wiring the authority into the composed runtime would require editing a pinned file,
     wire it only through `cli.py`/service-level composition; if that is impossible, deliver the
     authority + tests + documentation and record the single blocked wiring line per
     MASTER_BRIEF §6.
5. **Fixtures + tests**:
   - `tests/fixtures/ladder_evidence/` — synthetic session-evidence trees (clearly labeled
     `SYNTHETIC_MECHANICS_ONLY` in a manifest file inside each tree): one complete-and-clean
     tree, one with a missing artifact, one with a tampered SHA-256, one empty.
   - `tests/test_ladder_evidence.py`: assembly from each tree; INSUFFICIENT_EVIDENCE paths;
     determinism (same tree → same receipt hash, twice); continuity (second evaluation chains to
     the first, tampered prior receipt rejected); end-to-end assemble→evaluate→receipt through
     the CLI verb with an injected clock; and a test proving the nightly hook cannot change a
     nightly verdict.
   - Machine-evidence authority tests: unconfigured = identical behavior to today (assert the
     exact status strings); configured + valid evidence = verification passes but advancement
     still `HELD_SHADOW_ONLY`; configured + tampered evidence = rejection/demotion.
6. **`docs/LADDER_EVIDENCE_WIRING.md`** (new): the assembly schema (artifact type → evidence
   field), the fail-closed rules, receipt format, continuity handling, the operator procedure to
   run the first real evaluation post-merge, and the machine-evidence authority design +
   acknowledgment procedure. State plainly that fixture-based results prove mechanics only.

## Phase do-not-touch additions

- `alpaca_bot/autonomy_ladder.py` and the four pinned files: read constantly, edit never.
- Do not create, modify, or simulate anything under a real `runtime/` path — fixtures live in
  `tests/fixtures/` only.
- No changes to nightly/weekly verdict logic, reason codes, or dataset handling.

## Verification gates

All universal gates (MASTER_BRIEF §5) + `python tools\coverage_gate.py`, plus:

```powershell
python -m alpaca_bot.cli ladder-evaluate --evidence-root tests\fixtures\ladder_evidence\complete_clean --dry-run
```

must print an assembly result and decision without persisting anything, and the determinism test
must show identical receipt hashes across two runs.

## Definition of done

Assembler + CLI verb + nightly hook + machine-evidence authority implemented, all fail-closed
paths tested, wiring doc written, and a documented one-command operator procedure exists for the
first real ladder evaluation in the project's history.

## Out of scope

Changing any gate/threshold; enabling advancement; touching dataset/capture logic (Phase 4);
anything that claims an edge or marks evidence satisfied.

## Report

`docs/codex/reports/PHASE_3_REPORT.md` per MASTER_BRIEF §8, including the exact operator
command(s) for the first real evaluation as a follow-up item.
