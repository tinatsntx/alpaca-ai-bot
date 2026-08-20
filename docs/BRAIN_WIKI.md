# Brain machine memory and wiki

The Phase 8 brain is durable operational memory under `runtime/brain/`. Machine truth is append-only, canonical JSON stored by content hash; `runtime/brain/wiki/` is a generated Markdown mirror and never an authority source.

## Layout

- `failure_ledger/<sha256>.json` records a stable failure identity, reason code, first/last observation, count, diagnosis, landed fix reference, current status, and source-document hashes.
- `strategy_performance/<sha256>.json` records a strategy artifact and symbol, rolling outcomes or explicit unknowns, expectancy, drawdown, regime notes, lifecycle history, and evidence links.
- `lessons/<sha256>.json` records compact lessons linked to the supporting failure identities and source evidence.
- `wiki/Brain.md`, `Failures.md`, `Performance.md`, and `Lessons.md` are deterministic generated summaries.

The initial program-history seed contains 19 failure-ledger entries, 8 lessons, and 2 deterministic-strategy performance entries: 29 content-addressed records in total. The failures cover the three-event exit wedge, zero-headroom sizing, all three recovery deadlocks, measured IEX bar gaps, quote-completability starvation, capture/evidence failures, the twice-recurring ignored-amendment-artifact trap, the 2026-08-06 signed-candidate loss plus its symbol-terminalization and silent-exception defects, and the DIA IEX-sparsity condition that stranded the learning loop until the bounded 3-of-4 cohort mitigation. The DIA entry retains an unknown repeated-nightly occurrence count and a mitigated status; it does not imply successful subsequent nightly population. Source links and SHA-256 values bind the Phase 7 through Phase 11 specifications and reports used for the seed. Synthetic, reconstructed, no-trade, and incident-mechanics records make no edge or readiness claim.

## Mechanical hooks

Session-end and campaign-end hooks append allowlisted numeric/status fields and evidence hashes. A governance-transition hook mechanically appends promotion/demotion stages and their exact proposal, policy, source, and gate hashes. They discard raw social text, provider payloads, unrestricted reasoning, credentials, account identifiers, and other non-allowlisted fields. The hooks record unknown metrics explicitly instead of inventing wins, expectancy, or drawdown. Diagnosis and lesson prose remains reserved for the later external research operator; the runtime does not generate it.

The detailed local dashboard exposes `/brain`. It renders the verified generated Markdown as escaped read-only text, shows record counts and integrity state, and provides no mutation endpoint. Missing memory is shown as not initialized; content-address or canonicalization failure is shown as `INVALID_FAIL_CLOSED`.

The brain is observational. A write or render failure cannot alter a session result, a campaign result, a `NO_TRADE` decision, governance state, or execution authority.

## External operator archive

Phase 8 Stage 2 adds three content-addressed data-plane areas under `runtime/brain/`: `proposal_inbox/`, `attribution_reports/`, and `drafts/`. Proposal intake receipts live in `proposal_receipts/`. The external nightly agent uses `brain-operator-sync`; the bot does not run the agent itself.

Verified proposals are grammar data with arena-entry-only authority. Attribution prose is archived but never interpreted; only bounded allowlisted observation fields can influence grammar mutation search priors. Framework drafts require a summary, inert diff, tests-run transcript, and amendment preparation. Draft sync cannot apply a patch, write source or Git state, merge, push, or activate a draft. See `docs/BRAIN_OPERATOR_RUNBOOK.md`.
