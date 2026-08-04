# Phase 8 — Autonomous improvement: machine-gated promotion, strategy grammar, AI research operator

Work order for the next implementation agent. Read `docs/codex/MASTER_BRIEF.md`,
`AGENTS.md`, and `docs/codex/PHASE_7_TRADING_RECOVERY_AND_SWING.md` (for what
already exists) before editing. Operator authorization (conversation of
2026-08-04): close the strategy-level improvement loop completely — no human
approval anywhere between strategy discovery and paper execution. The sealed
framework boundary remains: framework changes are AI-drafted and staged but
applied only by an explicit human action. Do not weaken that split in either
direction.

## Mission

Make the loop below run nightly with zero human participation:

```text
AI proposes strategies -> arena evaluates on real fixtures -> machine gates
validate (holdout + live-shadow soak + risk bounds) -> automatic promotion
to paper canary -> real paper evidence accumulates -> AI analyzes outcomes
and proposes better -> repeat
```

## Task F — machine evidence authority and automatic promotion

The adaptive-governance layer already fails closed with
`MACHINE_EVIDENCE_AUTHORITY_NOT_CONFIGURED` — it was designed for exactly
this and never configured. Configure it:

1. Define the machine evidence authority as preregistered, content-addressed
   gate criteria (a sealed JSON policy artifact, amendment-tracked): minimum
   holdout score and sample count, minimum live-shadow soak sessions with
   bounded divergence between shadowed and realized decisions, maximum
   drawdown/turnover bounds, and minimum evidence maturity. Values must be
   written into the artifact once and hash-pinned; the loop cannot edit them.
2. Wire arena winners (immutable JSON strategy artifacts) through the
   existing registry lifecycle: registered -> shadow (automatic) ->
   paper-canary activation (automatic when every gate passes) -> automatic
   demotion on decay (existing demotion machinery stays).
3. Promotion capacity: at most one governed challenger active in paper at a
   time alongside the registered deterministic lanes; the champion/challenger
   bookkeeping already exists in adaptive_governance.py.
4. Every promotion/demotion writes a durable receipt naming the exact
   evidence hashes that satisfied each gate.

## Task G — strategy-as-data grammar

Expand the arena beyond parameter mutation to composition within a sealed
grammar so the system can invent genuinely new strategies without source
modification:

1. A bounded combinator grammar (indicators over the causal feature set,
   comparison/logic nodes, entry/exit/stop templates, sizing hooks bounded
   by the existing risk policies) serialized as immutable JSON artifacts
   with schema versioning and content addressing.
2. An interpreter that evaluates grammar artifacts inside the existing
   arena/evaluator with the same causal timing contract as registered
   strategies. The interpreter is framework (sealed); the artifacts are
   data (the loop's creative space).
3. Grammar depth/size/complexity caps and evaluation-cost budgets are part
   of the sealed interpreter, not the artifacts.

## Task H — AI research operator (external, scheduled)

An agent session scheduled nightly after the capture/evolution lane,
running OUTSIDE the bot (the bot stays offline-pure; the operator writes
into content-addressed inboxes the bot verifies before consuming):

1. Reads the runtime evidence corpus read-only: session receipts, arena
   campaign archives, attribution reports, fixture summaries.
2. Writes strategy proposals as grammar artifacts into a proposal inbox;
   the arena ingests verified proposals as candidate seeds in the next
   campaign. Proposals carry zero authority beyond arena entry; hostile-
   input rules from AGENTS.md apply (an LLM output can never directly
   select an order).
3. Writes an attribution/analysis report per session and per campaign into
   the archive; the arena uses these to set next-generation search priors.
4. Monitors reason codes and receipts for operational rot; when it detects
   a defect it authors a complete framework-change draft: branch with code,
   tests written AND executed, verification transcript, and amendment
   prepared — staged under a drafts area with a one-line summary. Applying
   a draft is a single explicit human action; nothing in the loop may
   merge, push, or activate framework changes autonomously. This split is
   the boundary of the whole design — implement it exactly.

## Task I — the brain wiki (operator-directed 2026-08-04)

A durable, append-mostly knowledge base giving the whole system instant
recall of what has failed and what works over time. Layout under
`runtime/brain/` (machine truth) with a generated human-readable wiki
mirror under `runtime/brain/wiki/`:

1. **Failure ledger** — one entry per distinct failure mode ever observed,
   keyed by reason code / exception class: first seen, last seen,
   occurrence count, root-cause diagnosis, the fix (commit + amendment) if
   landed, and current status (OPEN / FIXED / RECURRED). Seed it from this
   program's history: the exit-wedge chain, zero-headroom sizing, the three
   recovery deadlocks, IEX bar gaps, quote-completability starvation, the
   capture failures, and the ignored-amendment-artifact trap.
2. **Strategy performance memory** — per strategy artifact and per symbol:
   rolling win/loss, expectancy, drawdown, regime notes, promotion/demotion
   history with evidence hashes.
3. **Lesson index** — compact, citable statements ("IWM cannot complete
   decision-grade quotes on IEX most mornings", "sizing to 100% of a cap
   breaches on cents of drift") each linking to its supporting evidence.
4. Auto-updated: session-end and campaign-end hooks append entries; the AI
   research operator reads the whole brain at the start of every run (its
   long-term memory) and is the only writer of diagnosis/lesson prose;
   numeric fields are written mechanically from receipts. The status
   monitor's detailed dashboard gains a Brain page rendering the wiki.
5. Same trust rules as everything else: content-addressed appends, no
   secrets, no provider payloads, prose sanitized; the wiki is evidence
   summary, never authority.

## Constraints

- Everything in AGENTS.md stands: paper-only, long-only, no live mode, no
  broker construction outside approved roots, NO_TRADE fail-closed, no
  secrets in logs or artifacts.
- The nightly holdout discipline from Phase 7 Task D is unchanged and
  applies to machine-gate scoring too: holdout access stays once weekly,
  ledgered.
- The machine-gate policy artifact, the grammar interpreter, and the
  promotion wiring are framework: sealed, amendment-tracked, human-applied.
  Strategy artifacts, proposals, campaign archives, and attribution reports
  are data: the loop owns them end to end.
- Bound-file changes ride the next amendment revision; verify every new
  artifacts/ file is actually git-tracked (`git add -f` — the ignore rule
  has silently swallowed two amendment artifacts already).

## Verification

Full offline suite with AAB4_CI_OFFLINE=true, static guard, pinned ruff and
pyright, deterministic replay, amendment-chain binding tests, plus new
end-to-end tests: a synthetic winner passes every machine gate and is
promoted to paper-canary registration with zero human steps; a winner
failing any single gate is not; a decayed champion is demoted; a tampered
proposal artifact is rejected at the inbox. Report per the standard phase
format with safety attestation.
