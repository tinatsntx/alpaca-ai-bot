# Phase 9 — Session resilience: stop losing whole days to one symbol or one hiccup

Work order for the next implementation agent. Read `docs/codex/MASTER_BRIEF.md`,
`AGENTS.md`, and the Phase 7/8 work orders and reports before editing.
Operator-authorized 2026-08-06 after a live incident. Independent diagnoses by
the orchestrator and by Codex agree on every point below.

## The incident (2026-08-06, evidence-verified)

| Time (UTC) | Event |
|---|---|
| 13:31:25 | Startup risk snapshot clean: reconciled, flat, equity 30005.13 |
| 14:01:00 | IWM breakout bar passes every registered V1R2 gate |
| 14:01:05.9 | IWM wins the daily lock with an admitting quote 60 ms old, spread 1.33 bps (Task E admission worked) |
| 14:01:06.5 | **A complete, signed BUY candidate is emitted** (`opening_range_breakout`, `later_event_confirmed`) with a candidate proof |
| ~14:01:06 | Executor stack construction throws; swallowed by a bare `except Exception:` → `PERCENTAGE_RISK_INPUTS_UNAVAILABLE`, BLOCKED_SAFE, controller tripped to `NO_NEW_ENTRIES` |
| 14:06:00 | The five-minute window expires unattended |
| 14:22:55 | Next evaluation reports `signal_expired` |
| 14:22:55 | `_terminal_candidate_expiry` marks the **whole session** NO_TRADE and schedules tomorrow's open — with ~5.5 hours of official session remaining |
| 18:22 | Controller finally back to DETERMINISTIC_CANARY_READY |

Zero broker mutations; the account stayed flat and healthy throughout. The
strategy did not conclude "no edge" — it found a trade and the runtime lost it.
**Today's zero-trade result is not strategy-performance evidence and must not
be counted as such.**

Two independent defects produced it.

## Defect 1 — a single symbol's expiry terminalizes the entire session

`alpaca_bot/autonomous_session.py:2749-2771`: when the locked candidate expires,
the release-and-rescan path (`_release_data_starved_candidate`) is entered
**only** when `"stale_decision_quote"` is among the evaluation reason codes.
Today's code was `"signal_expired"`, so control fell through to
`_terminal_candidate_expiry`, which marks the session NO_TRADE and schedules the
next open (`autonomous_session.py:~4052`). The durable record proves only IWM was
ever locked (`locked_symbols_json = ["IWM"]`); SPY, QQQ, and DIA were never
exhausted. Every later watchdog pass then returned
`SESSION_TERMINAL_RECORD_REUSED`.

### Required behavior

1. Expiry of a locked candidate expires **that symbol's** opportunity only.
2. The session continues scanning the remaining unlocked symbols.
3. Preregistration integrity is unchanged: a symbol in `locked_symbols` can
   never be re-locked, each symbol still gets at most one immutable anchor per
   session, and a price- or gate-based outcome is still never retried.
4. Replace the single-use `candidate_relock_used` boolean with a per-symbol
   exhaustion model bounded by the frozen universe (at most one lock per
   symbol, so at most four locks per session).
5. Terminalize the day only when every symbol is exhausted, the entry cutoff
   (`session.close_utc - SESSION_EXIT_BUFFER`) is reached, or a genuine
   terminal safety condition occurs.
6. Global risk limits are unaffected: still at most one concurrent position and
   the registered per-session round-trip cap.
7. Distinguish the causes durably in the receipt: symbol-scoped expiry
   (`SYMBOL_OPPORTUNITY_EXPIRED_SCAN_CONTINUES`) versus true session terminals
   (`ALL_SYMBOLS_EXHAUSTED_NO_TRADE`, `NO_QUALIFYING_BREAKOUT_BEFORE_CUTOFF`).

## Defect 2 — a transient infrastructure failure is silent and fatal

`alpaca_bot/autonomous_session.py:2797-2882`: the try block spans stack
construction, the decision fence, the risk-snapshot capture, and sizing; its
`except Exception:` records **no exception class and no failing step**, then
returns a blocked receipt that trips the controller into `NO_NEW_ENTRIES`.

Evidence narrowing for this incident: no `startup_reconciliation` audit row was
written at 14:01, and `compose_production_canary_stack` always writes one when
it reaches its reconcile step — so the throw occurred earlier in that factory
(controller-state check, account-binding read, preflight-client construction, or
the `get_account()` GET). The identical checks passed at 13:31 and 14:22, which
points to a transient provider/network failure, but the swallowed exception
makes certainty impossible. That blindness is itself the defect.

### Required behavior

1. Record the **sanitized exception class name** (a code literal, never message
   text, provider payloads, or secrets) plus a **failing-step marker**
   (`STACK_FACTORY`, `DECISION_FENCE`, `RISK_SNAPSHOT`, `SIZING`) in the
   evidence and the receipt reason codes. Mirror the existing precedent in
   `autonomous_canary.py::_uncertain_result`.
2. Narrow the `except Exception:` to the specific recoverable classes, letting
   genuine programming errors surface rather than be silently absorbed.
3. **Bounded in-window retry**: on a transient failure, retry the failed step up
   to 3 times with short backoff while the causal window is still open
   (`risk_decision_at < proof.signal_expires_at_utc` and the quote-age bound
   still satisfiable). This alone would likely have rescued today's trade.
4. If the window closes despite retries, release the symbol's opportunity
   through the Defect 1 path and continue scanning — do **not** terminalize.
5. A transient infrastructure failure must not trip the controller into
   `NO_NEW_ENTRIES`. Reserve safety trips for genuine safety conditions
   (ownership ambiguity, reconciliation mismatch, integrity failure).

## Defect 3 — the operator display misreports the state

`SESSION COMPLETE` is shown after a symbol-scoped expiry. The monitor and
dashboard must distinguish:

- `SCANNING — <symbol> opportunity expired, N symbols remaining`
- `SESSION COMPLETE — all symbols exhausted` / `— entry cutoff reached`
- `BLOCKED — infrastructure retry in progress`

## Constraints

Everything in `AGENTS.md` stands unchanged: paper endpoint only, long-only, no
live mode, no broker construction outside approved roots, `NO_TRADE`
fail-closed, no secrets or provider payloads in logs or artifacts. Causal
timing contracts, the one-anchor-per-symbol rule, quote freshness and spread
bounds, and every registered risk limit are unchanged — this phase changes only
**blast radius and observability**, never admission criteria or risk.

`autonomous_session.py` is amendment-bound: ride the next revision (r14; r13 is
head). Verify every new `artifacts/` file is actually git-tracked (`git add -f`
— the ignore rule has swallowed amendment artifacts twice). Write LF line
endings, and re-seal after any post-sealing edit.

## Verification

Full offline suite with `AAB4_CI_OFFLINE=true`, static guard, pinned ruff and
pyright, deterministic replay, and the amendment-chain binding tests. New tests
must cover:

- a locked symbol expiring releases only that symbol and the scan continues to
  the next qualifying symbol, which can then trade;
- an expired symbol can never be re-locked in the same session;
- the session terminalizes only after all four symbols are exhausted, or at the
  entry cutoff;
- a transient stack-construction failure retries inside the window and succeeds
  on a later attempt;
- a persistent failure releases the symbol without tripping `NO_NEW_ENTRIES`;
- the sanitized exception class and failing-step marker appear in the receipt,
  and no message text, payload, or secret ever does;
- price- and gate-based rejections remain terminal for that symbol, never
  retried.

Add the incident and both defects to the brain failure ledger. Report per the
standard phase format with the safety attestation.
