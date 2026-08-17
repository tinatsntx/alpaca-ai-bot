# Phase 10 — The self-inflicted staleness race that blocks every entry

Work order. Read `docs/codex/MASTER_BRIEF.md`, `AGENTS.md`, and the Phase 7-9
work orders and reports first. Operator-authorized 2026-08-17 after a live
incident that the Phase 9 instrumentation finally made legible.

## The incident (2026-08-17, evidence-verified)

Audit trail from `runtime/core.sqlite3` `audit_events`, plus session evidence:

| Time (UTC) | Event |
|---|---|
| 14:11:08.183 | Decision quote captured for IWM: bid 304.21 / ask 304.23, spread ~0.7 bps |
| 14:11:09.765 | `paper_arm_issued` (canary profile) |
| 14:11:11 | `intent_persisted` — IWM, client order id assigned |
| 14:11:11 | `percentage_execution_intent_persisted` — **approved_quantity 1.962666** (~$597) |
| 14:11:12 | `percentage_execution_authority_revalidated` — passed |
| 14:11:12 | `dispatch_risk_revalidated` — passed; approval window ends 14:11:15.417 |
| **14:11:13.636** | **`dispatch_blocked` — `reason=dispatch_risk_rejected`, `reason_codes=["quote_stale"]`** → `ExecutionFrozen`, store frozen |
| 14:11:13 | `controller_revoked_entry_retired` — `broker_order_confirmed_absent: true`, `submission_attempts: 0` |
| 14:11:13 | `autonomous_canary_failed_closed` — `PERCENTAGE_ENTRY_SUBMISSION_UNCERTAIN` |

Session terminal: `SAFE_DISABLED` / `ENTRY_BLOCKED_OR_UNCERTAIN`. Broker
mutations: 0. Account flat at $30,005.13 throughout — nothing was ever at risk.

The strategy worked. Risk sizing worked. Every authority check passed. The trade
died at the last gate because the decision quote was **5.453 seconds old** against
a **5.000 second** bound — a miss of 0.453 s.

## Root cause: the bound is applied twice, and the bot's own work spends it

`max_quote_age` (5 s) is enforced at the decision *and* again at the very end of
dispatch (`execution.py::_require_final_dispatch_window`, `quote_stale`). Between
those two checks the executor does real, unavoidable work:

- issue the arm token;
- persist the durable intent and the percentage authority;
- revalidate the percentage authority;
- revalidate dispatch risk against durable ledger metrics;
- `_pre_submit_broker_truth`: re-read **account, clock, asset, open orders, and
  positions** — five sequential network GETs.

That pipeline measured ~5.45 s on 2026-08-17. The freshness budget is consumed by
the bot itself, so the final gate rejects the trade for staleness it caused. This
is a structural race, not bad luck: it will fail nearly every time, and the one
successful entry on 2026-07-28 (filled at 15:13:11Z) was a timing fluke on the
right side of the same margin.

Critically, **the entry is a MARKET order** (`execution.py`,
`build_order_intent(..., order_type=OrderType.MARKET)` in
`approve_percentage_and_persist`). There is no limit price protecting the fill,
so simply widening `max_quote_age` would be a genuine safety regression: a market
order submitted against a stale observation can fill materially away from the
price the position was sized against. **Do not widen the bound.**

## The fix: re-read the quote at dispatch, and gate on price truth

`_pre_submit_broker_truth` already re-reads account, clock, asset, orders, and
positions *fresh* at dispatch and freshness-checks each one. The quote is the
single decision input that is **not** re-read — it is judged stale against an
advancing clock. Close that asymmetry.

1. **Inject a fixed-origin quote refresher into the executor.** Add an optional
   constructor dependency to `OrderExecutor` (a callable returning a fresh
   `MarketQuote` for a symbol) and wire it in
   `autonomy_runtime.py::compose_production_canary_stack` from the existing
   GET-only market-data adapter already constructed there. Default `None`
   preserves today's exact fail-closed behavior for tests and every other
   caller — no silent behavior change where the dependency is absent.
2. **Validate freshness and spread against the fresh read**, not the decision
   quote: fresh quote age within `max_quote_age`, spread within
   `max_spread_bps`, bid/ask structurally valid.
3. **Add a bounded price-drift gate (new, strictly tighter).** Reject when the
   fresh ask exceeds the risk-approved `worst_case_entry_price` by more than
   **25 bps**. Rationale: Phase 7 gave sizing a 50 bps execution-drift headroom
   (`EXECUTION_DRIFT_HEADROOM_FACTOR = 0.995`), so a 25 bps upward drift is
   mathematically absorbed by that headroom and the position-notional cap still
   holds. Downward drift is favorable for a long entry and needs no bound
   beyond the existing structural checks.
4. **Re-verify the notional against the fresh price**: the approved quantity
   times the fresh ask must still satisfy the position-notional and
   gross-exposure caps that the percentage authority was issued under. Reject if
   not — never silently resize.
5. **Keep evidence anchored to the decision quote.** The candidate, its proof,
   and the risk decision continue to reference the original decision quote; the
   dispatch quote is recorded as separate dispatch evidence (event id, event
   time, bid/ask, spread, measured drift versus the approved reference). The
   causal contract and preregistration integrity are untouched.
6. **Preserve fail-closed defaults everywhere**: no refresher, a failed refresh,
   an unfresh refresh, a wide spread, an out-of-tolerance drift, or a notional
   breach all reject exactly as today. This phase only removes rejections the
   bot inflicted on itself.

### Secondary (recommended, not required)

Reduce pipeline latency so the margin is not marginal: the five pre-submit
broker reads are sequential and independent — the account, clock, asset, orders,
and positions reads can be issued together, and the asset snapshot is
effectively static within a session and can be cached per session with its own
freshness bound. Measure and record the dispatch pipeline duration in evidence
so this margin is observable in future sessions rather than inferred from
timestamps.

## Amendment and sealing

`alpaca_bot/execution.py` is bound by
`artifacts/baselines/paper_execution_authority_source_binding_20260814_r1.json`,
and `alpaca_bot/autonomy_runtime.py` by the runtime successor chain whose head is
`strategy_v1_runtime_v9_source_amendment_20260814_r21.json`. Both seals are
**regenerated by tooling, not hand-authored**:

```powershell
python tools\build_paper_execution_authority.py --approved-at <UTC> --reason <REASON>
python tools\build_runtime_source_successor.py --approved-at <UTC> --reason <REASON>
```

Run the authority builder first, then the runtime successor (it joins the
authority seal), after **all** source edits are final — any later edit
invalidates both. Confirm every new `artifacts/` file is git-tracked
(`git add -f`; the ignore rule has silently swallowed amendment artifacts
three times). LF line endings only.

## Constraints

Unchanged from `AGENTS.md`: paper endpoint only, long-only, no live mode, no new
broker construction site, owned-intent-only mutations, `NO_TRADE` fail-closed, no
secrets or provider payloads in logs or artifacts. `max_quote_age`,
`max_spread_bps`, every risk limit, and every admission criterion keep their
registered values. The quote refresher must use the existing fixed-origin GET-only
market-data adapter — no new network client, no new endpoint.

## Verification

Full offline suite with `AAB4_CI_OFFLINE=true`, static guard, pinned ruff and
pyright, deterministic replay, amendment-chain binding tests, and
`python tools\verify_release.py`. New tests must cover:

- a decision quote older than `max_quote_age` at dispatch, with a fresh
  refreshed quote inside tolerance, **submits successfully** (the 2026-08-17
  regression);
- no refresher injected → rejects exactly as today (fail-closed default);
- refresher raises → rejects, no submission, no partial state;
- refreshed quote itself stale → rejects;
- refreshed spread beyond `max_spread_bps` → rejects;
- fresh ask more than 25 bps above the approved reference → rejects with a
  distinct drift reason code;
- fresh ask below the reference (favorable) → submits;
- approved quantity times fresh ask breaching the notional cap → rejects;
- dispatch-quote evidence is recorded with event id, times, spread, and measured
  drift, and contains no secrets or provider payloads;
- the candidate, proof, and risk decision still reference the original decision
  quote (evidence anchoring unchanged).

Add the incident and this race to the brain failure ledger, including the
measured 5.453 s pipeline duration as the baseline to improve on. Report per the
standard phase format with the safety attestation.

## Operator note

Today's freeze (`dispatch_risk_rejected`, 14:11:13.636) leaves entry authority
disabled until a clean session completes
(`NEXT_ELIGIBLE_CLEAN_SESSION_NOT_COMPLETE`). Recovery paths for exactly this
freeze reason exist in `autonomous_canary.py`, `cli.py`, and the runtime's
terminal-flat allowance, so the next session open is expected to clear it —
**verify `system_state.frozen == 0` shortly after the next 08:31 America/Chicago
open** before assuming the session can trade.
