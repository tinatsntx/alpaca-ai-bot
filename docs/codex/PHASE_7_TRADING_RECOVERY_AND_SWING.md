# Phase 7 — Trading recovery, registered V1R2 day strategy, and the swing lane

Work order for the next implementation agent (Codex). Read
`docs/codex/MASTER_BRIEF.md`, `AGENTS.md`, and this file completely before
editing. Everything here was prepared on 2026-07-28 by a prior agent session
(Claude Fable 5) that ran out of budget mid-phase; this document is the
authoritative continuation plan. Work directly on `main` (operator
instruction: no PRs). The branch `codex/v1r2-r5-wip` holds a complete
work-in-progress snapshot of the unfinished edits described below — use it as
the reference implementation, but re-apply deliberately; do not blind-merge.

## 0. Context you must not skip

The operator's complaint was "two days with no trades; something isn't
right." The forensic result (all evidence quoted from
`runtime/autonomy/session_evidence/**` and the paper API):

1. **7/24 (Fri)** — SPY entry filled 14:58:10Z, the session engine crashed
   two seconds later (`SESSION_ENGINE_EXCEPTION`), and the position was
   flattened at 15:28:42Z only by the owner-scoped *emergency* exit after the
   arm token expired. Later repaired to `COMPLETE`.
2. **7/27 (Mon)** — zero orders. Cause: strategy starvation, not authority.
   IEX one-minute bar gaps disqualified DIA (4,170 `bar_gap_no_trade`
   records), QQQ (2,405), and IWM (1,294) for the whole session; SPY was
   clean but never produced a bar that simultaneously passed breakout
   (+2 bps over the 30-minute opening-range high), relative volume ≥ 1.25,
   and regime == RISK_ON before the cutoff. Terminal:
   `NO_QUALIFYING_BREAKOUT_BEFORE_CUTOFF`.
3. **7/28 (Tue)** — entry filled 15:13:11Z sized to exactly 100% of the 2%
   notional cap ($600.05); a $0.016 adverse mark then breached the strict
   post-fill invariant (`POSITION_NOTIONAL_LIMIT_BREACH`) mandating
   `HARD_STOP_OWNER_SCOPED_EXIT`; that exit wedged in a BLOCKED_SAFE retry
   loop (`DECISION_GRADE_QUOTE_STALE`, then `ExecutionFrozen` from the
   emergency-cleanup gate allowlist).
4. `paper_order_authority: DISABLED` in `latest_status.json` is a derived
   display field (`autonomy_service.py:1827-1855`), not a blocker.

**Already landed on `main` (commit `6d1e4ca`)**: the exit-wedge fix.
Owner-scoped risk-reducing exits now tolerate `quote_stale`,
`spread_too_wide`, and `data_gap` at the canary pre-check
(`autonomous_canary.py::_market_data_rejection_reasons(risk_reduction_exit=True)`),
the emergency-cleanup evaluation (`execution.py::_EXIT_DATA_QUALITY_BYPASS_REASONS`),
and the final dispatch window (`execution.py::_require_final_dispatch_window(emergency_cleanup=...)`).
Ownership/lease/paper-host/RTH/fresh-broker-read gates are unchanged.
Uncertain canary results now record the sanitized exception class.
Regression tests: `tests/test_autonomous_canary.py` (5 new),
`tests/test_core_execution_reconciliation.py` (rewritten stale-data test +
missing-quote companion).

**Operator authorization on record** (conversation of 2026-07-28): revise the
day strategy so it actually trades, add a swing lane with overnight paper
holds, keep everything paper-only/long-only, commit to `main`. Treat this as
the `HUMAN_AUTHORIZED_*` origin for the r5 amendment below. Do not weaken
anything beyond what is explicitly specified here, and record every change
truthfully in the amendment document.

## 1. Task A — finish the r5 source-binding amendment and the V1R2 strategy

State on `codex/v1r2-r5-wip` (commit `e2d8a4b`), all tested except the
amendment machinery:

- `alpaca_bot/strategy.py` — adds `REGISTERED_V1R2_STRATEGY_VERSION`
  ("REGISTERED_V1R2"), a registered-values branch in
  `OpeningRangeConfig.__post_init__` (identical to FROZEN_V1 except
  `min_relative_volume = 1.10` and
  `allowed_regimes = (Regime.RISK_ON, Regime.RANGE_BOUND)`; same
  `strategy_id` "ORB_30M_EXPIRY_5M_V1", same 30m/5m/1m timing contract), and
  the `registered_v1r2_config()` factory. Rationale: index ETFs diversify
  away single-name volume spikes and the IEX feed undercounts consolidated
  volume, so 1.25×/RISK_ON-only starves the lane (see §0.2 and the research
  appendix in §4).
- `alpaca_bot/autonomous_session.py` — imports the factory and constructs
  the live strategy with it at both construction sites (search
  `registered_v1r2_config(expected_feed=Feed.IEX)`).
- `alpaca_bot/percent_equity_risk.py` — `EXECUTION_DRIFT_HEADROOM_FACTOR =
  Decimal("0.995")` applied to the six exposure-denominated capacity terms
  in `size_percent_equity_entry` (position, gross, leverage, cluster,
  total-open-risk, cluster-open-risk). Policy values and `policy_sha256` are
  unchanged; this fixes §0.3.
- `tests/test_percent_equity_risk.py` — updated exact-notional assertion
  (4975.000) + new `test_sizing_headroom_survives_post_fill_mark_drift`.
- `tests/test_strategy_v1r2.py` — new, 5 tests, all passing.
- `alpaca_bot/autonomous_canary.py` — accepts both registered versions
  (`REGISTERED_STRATEGY_VERSIONS`) in `_require_frozen_config` and
  `_entry_rejection_reasons` (reason code `STRATEGY_VERSION_NOT_REGISTERED`).
  NOTE: on `main` these V1R2 acceptance edits were deliberately reverted;
  re-apply them from the WIP branch when you land Task A.
- `alpaca_bot/autonomy_runtime.py` — **incomplete**. Done so far: constants
  `R4_SOURCE_BINDING_AMENDMENT_MANIFEST`,
  `PINNED_R4_SOURCE_BINDING_AMENDMENT_BYTE_SHA256 =
  c2a32eb4b02668aecfcab214033cd853981a68f527b62d2787f75e4a315b3a5c`,
  `PINNED_R4_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256 =
  30289749147ca833eb0da79473976dfe5576d670901fd453dca503df46855ca7`,
  `SOURCE_BINDING_AMENDMENT_MANIFEST` repointed to
  `artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260728_r5.json`,
  `SOURCE_BINDING_AMENDMENT_R5_REPLACEMENTS`,
  `SOURCE_BINDING_AMENDMENT_CHAIN_REPLACEMENTS`, and the old head loader
  renamed to `_load_r4_source_binding_amendment(*, repository_root,
  successor_replacements)` with the r4 path constant. A fail-closed bridge
  stub currently occupies `_load_source_binding_amendment`.

Remaining steps, in order:

1. In `_load_r4_source_binding_amendment`, add successor handling to the
   row loop exactly like `_load_r3_source_binding_amendment` does (lines
   ~682-716 of the pre-edit file): if `successor_replacements` contains the
   row key, verify `successor.prior_length_bytes/prior_sha256 ==` this row's
   effective values instead of hashing the working-tree file; else verify
   the file bytes. Then build `downstream_replacements =
   dict(successor_replacements); downstream_replacements.update(observed)`
   and pass it to `_load_r3_source_binding_amendment`.
2. Replace the bridge stub with a real `_load_source_binding_amendment`
   (the r5 head), copying the r4 loader's shape with these literals:
   - `schema_version == "strategy-v1-runtime-v9-source-amendment-v5"`
   - `manifest_id == "strategy-v1-runtime-v9-source-amendment-20260728-r5"`
   - `status == "SEALED_ADDITIVE_PAPER_ONLY"`
   - `approval_origin == "HUMAN_AUTHORIZED_STRATEGY_REVISION"`
   - predecessor path/pins = the R4 constants above
   - immutable_parents = same pinned strategy-V1/runtime-V9 values as r4
   - authority block: `strategy_parameters_changed is True` (required —
     this amendment IS a strategy revision and must say so),
     `risk_policy_changed is False` (policy hash unchanged),
     `sizing_implementation_changed is True` (new field, require it),
     `execution_authority_expanded is False`,
     `production_symbol_universe_changed is False`,
     `adaptive_champion == "NO_TRADE"`, `strategy_edge == "NO_EDGE_CLAIM"`,
     `live_money_execution == LIVE_MONEY_AUTHORITY`
   - per-row `scope == "HUMAN_AUTHORIZED_STRATEGY_REVISION_PAPER_ONLY"`
   - rows restricted to `SOURCE_BINDING_AMENDMENT_R5_REPLACEMENTS`; the
     head has no successors, so verify current file bytes for every row
   - chain: `previous = _load_r4_source_binding_amendment(repository_root=root,
     successor_replacements=observed)`; verify `previous` matches the R4
     pins; merge exactly like the r4 loader merges r3 (ancestor keeps its
     `prior_*`); final order check against
     `SOURCE_BINDING_AMENDMENT_CHAIN_REPLACEMENTS`.
3. Decide the final r5 row set from what actually changed. The committed
   tuple anticipates Task B touching `alpaca_bot/cli.py` and
   `alpaca_bot/production_risk.py`; if you land Task A without Task B,
   remove those two rows from `SOURCE_BINDING_AMENDMENT_R5_REPLACEMENTS`
   and `SOURCE_BINDING_AMENDMENT_CHAIN_REPLACEMENTS` (a row whose prior and
   effective bytes are identical is rejected by design).
4. Author the r5 JSON. Mirror `artifacts/baselines/
   strategy_v1_runtime_v9_source_amendment_20260727_r4.json` field-for-field
   with the literals from step 2, `reason`
   `"REGISTER_V1R2_DAY_STRATEGY_GATES_AND_EXECUTION_DRIFT_SIZING_HEADROOM"`,
   the inherited `validated_paper_execution` block copied verbatim from r4,
   and one `replacements[]` row per changed bound file with exact
   prior/effective `length_bytes`/`sha256`. Priors come from the current
   amendment chain state, i.e. for `alpaca_bot/cli.py` and
   `alpaca_bot/autonomy_runtime.py` the r4-effective hashes, for
   `alpaca_bot/autonomous_session.py` the r3-effective hash, and for
   files never amended before (`strategy.py`, `percent_equity_risk.py`,
   `production_risk.py`, `tests/test_percent_equity_risk.py`) the original
   manifest hashes (`artifacts/research/strategy_specification_v1_manifest.json`).
   Effective hashes are the final working-tree bytes — compute them LAST,
   after every code edit including `autonomy_runtime.py` itself. Compute
   `integrity.content_sha256` with the same canonicalization the loaders
   check: UTF-8 JSON, sorted keys, separators `(",", ":")`,
   `ensure_ascii=False`, over the document minus the top-level `integrity`
   key. Script this; do not hand-compute.
5. Update `tests/test_autonomy_runtime.py`: the repo-copy fixtures at
   ~lines 852-855 list every amendment file to copy — add r4 and r5 paths;
   any test asserting the head manifest id/schema needs the r5 literals.
   Add a drift test mirroring
   `test_frozen_strategy_manifest_rejects_bound_source_drift_at_runtime`
   for one r5-bound file (e.g. append a byte to `strategy.py` in a copied
   tree and expect `TrustedRuntimeError`).
6. Verification gate for Task A (all must pass before commit):
   `python -m unittest discover -s tests -v` (full suite, with
   `AAB4_CI_OFFLINE=true` for the runner variant), `python -m
   alpaca_bot.static_guard`, pinned `ruff check` and `pyright` (pyproject
   scope), `python -m compileall -q alpaca_bot tests`, `python
   tools/coverage_gate.py`, and the deterministic replay command from
   `AGENTS.md`. Then, critically: `python -m alpaca_bot.cli --state-root
   runtime paper-preflight --profile canary --symbol SPY --env-file .env`
   during market hours must NOT fail with
   `PAPER_CANARY_LOCAL_PROOF_INVALID` — that command exercises
   `load_frozen_strategy_manifest_binding` against the live tree and is the
   proof the amendment chain is correct. The live scheduled tasks build the
   session engine through the same loader at 08:31 America/Chicago; a wrong
   amendment bricks the next session (fail-closed BLOCKED_SAFE, recoverable
   by fixing the artifact, but it costs a trading day).

## 2. Task B — swing lane (overnight paper holds)

Design decided after mapping every constraint; follow it unless you find a
concrete defect in it:

- **Modules — DONE, landed on `main`:** `alpaca_bot/swing_strategy.py`
  (Connors-style daily-bar engine: long entry iff close > SMA200 and
  RSI(2) < 10; exit on RSI(2) > 70, close > SMA5, 2×ATR(14) stop breach,
  trend loss, or 10-session time stop; Wilder RSI/ATR implementations) and
  `alpaca_bot/swing_risk.py` (`SwingRiskPolicy`: 0.40% risk/trade, 5%
  position, 15% gross, 1.20% open risk, max 3 concurrent, long-only,
  overnight allowed, live money forbidden — inside the `swing_v1_status()`
  upper limits already declared in `percent_equity_risk.py`), with
  `tests/test_swing_strategy.py` and `tests/test_swing_risk.py` (53 tests,
  green). They are deliberately broker-free; only the wiring below remains.
- **Execution wiring:** a new `swing-run` CLI command in `alpaca_bot/cli.py`
  (cli.py is the SG022-approved composition root). Daily-evaluated, no
  resting GTC orders in v1: once per session (invoke from
  `alpaca_bot/autonomy_service.py`'s session phase as a subprocess, the way
  research_worker is invoked), fetch daily bars GET-only for SPY/QQQ/IWM/DIA,
  evaluate signals, size entries with `swing_risk`, and submit DAY market
  orders through the existing `OrderExecutor` with run ids prefixed
  `swing_`, a dedicated `RiskProfileName.SWING` legacy profile (extend
  `config.py` — unbound — with `allow_overnight=True` permitted ONLY for
  that profile; keep every existing profile's invariant), and exits via
  `close_owned_quantity`. Positions persist overnight in the shared
  `runtime/core.sqlite3` ownership ledger.
- **Cross-lane coexistence (the part that must not be skipped):**
  1. Day-lane preflight `account_flat` (computed in `cli.py` paper-preflight)
     must become "flat excluding swing-owned positions" — query the shared
     store for `swing_`-prefixed owned positions and subtract; `no_open_orders`
     needs no change (no resting swing orders overnight).
  2. Day-lane `startup_flat` in
     `autonomous_session.py::_risk_context` (line ~3048) must likewise
     exclude swing-owned position count, or every day entry is rejected
     with `STARTUP_STATE_AMBIGUOUS` while a swing position is open.
  3. Day-lane exposure caps: in `production_risk.py`'s snapshot builder,
     subtract swing-owned marked exposure from
     `total_account_gross_exposure` / `cluster_gross_exposure` /
     `symbol_gross_exposure` so the 2% day-sleeve caps meter the day sleeve
     only; the swing sleeve enforces its own 15% gross cap at decision
     time. Document that account-wide leverage stays ≤ 1.0 structurally
     (long-only, cash-bounded, 10% buying-power reserve).
  4. Reconciliation already passes: swing fills live in the same owned-fills
     ledger, and `_read_and_reconcile` matches broker state against the
     whole ledger.
  All three touched files are bound → include their rows in r5 (they are
  already in the committed tuple).
- **Scheduling:** no new Windows task in v1. Hook the swing evaluation into
  the existing `session` phase (`autonomy_service.py`, unbound) after the
  day worker launches, or the `premarket` phase using previous-close daily
  bars. Log a receipt into `session_evidence` mirroring the existing
  evidence style.
- **Safety boundary (non-negotiable, from `AGENTS.md`):** paper endpoint
  only, long-only, no extended hours, no new broker construction site, no
  account-wide cancel/liquidate, owned-intent-only mutations, `NO_TRADE`
  fail-closed. The swing lane must not print or persist secrets.

## 2b. Task C — gap-tolerant live scanning (operator-approved 2026-07-29)

Motivation: on the free IEX feed a single missing one-minute bar raises
`DataGapError` in `strategy.py::select_qualifying_signal` and
`production_session_engine.py` converts it to `bar_gap_no_trade`, excluding
the symbol for the entire session. In practice this collapses the day-lane
universe to SPY (2026-07-27: DIA 4,170 gap records, QQQ 2,405, IWM 1,294;
DIA misses ~27% of minutes on IEX on a bad day). The operator has decided
NOT to purchase the SIP subscription for the paper stage; instead, extend
the bounded causal imputation contract that already exists for the
historical-capture path (`README.md` §normalization; prior-close OHLC,
zero-volume continuity bars after a fixed absence-confirmation delay) to
the live universe scan.

Hard constraints — all four are non-negotiable and each needs a test:

1. **An imputed bar may never anchor a candidate, contribute to any feature
   window (opening range, relative volume, regime, ATR), or supply an
   executable or outcome mark.** Any window touching an imputed minute
   produces no signal for that bar. Gap tolerance exists solely to remove
   the whole-session death penalty; every trade decision must remain 100%
   observed-data. This mirrors the capture contract exactly — reuse its
   vocabulary and bounds, do not invent parallel ones.
2. **Retain the fail-closed absence bounds** (open-minute absent, or more
   than the frozen total/consecutive/fraction limits missing → the symbol
   stays excluded for the session). A broken feed must not be papered over.
3. **Record per-symbol observed/imputed counts in the session evidence**
   (extend the `bar_batch` or `symbol_data_no_trade` payloads) so ladder
   evidence can see how much of each session's scan relied on tolerance.
4. **Keep the feed identity in every receipt** (already the case — do not
   regress it).

Live-money transition property this design guarantees: on a SIP feed there
are no gaps, so the imputation path never activates and behavior converges
to the untouched code path. The evidential caveat belongs in the report and
`docs/KNOWN_LIMITATIONS.md`: paper performance measured on IEX+imputation
is evidence about that data regime; before any live-money stage advance,
upgrade the feed to SIP and run a fresh paper soak so advancement evidence
matches the regime that will actually be traded. Do not treat IEX-era
evidence as transferable.

Where it lands: the contiguity check lives in `strategy.py` (bound) and the
scan wrapper in `production_session_engine.py` /
`production_session_market_data.py` (both v9-bound) — prefer implementing
the imputation in the market-data layer so `strategy.py` stays untouched if
possible; either way this requires the next source-binding amendment
revision (follow the r5 pattern Task A established). DIA expectations
should stay modest regardless — its IEX sparsity reflects genuinely low
venue activity, and the ORB signal quality on the least active ETF is
structurally weaker at any feed tier.

## 3. Immediate operational notes (do these first)

1. **A SPY position (0.811493 shares, entry 739.44, run
   `autocanary_20260728_c12daa2be8d36c643785`) may still be open** from the
   7/28 incident with a mandated-but-wedged hard-stop exit. The fix is on
   `main`, but the long-lived session worker process predates it. If the
   position is still open (read-only check: GET /v2/positions with the .env
   paper keys), end the running `\AlpacaAdaptivePaperV4\Session` task
   instance (`schtasks /End /TN "\AlpacaAdaptivePaperV4\Session"`); the
   Watchdog task recovers the session in a fresh process within ~5 minutes
   using the fixed code and flattens through the owner-scoped recovery
   path. Verify the flatten in the account afterward.
2. As of 2026-07-28 ~18:15Z the incident position was flattened by the
   watchdog running the fixed code (entry `filled`, stranded exit
   `rejected`, fresh emergency exit `filled`; account flat at $30,004.59),
   but the `dispatch_risk_rejected` store freeze had not yet cleared and the
   controller sat in `OWNER_SCOPED_CANCEL_OR_EXIT_WHEN_REQUIRED`. The
   verified-flat unfreeze in `safe_disable_if_flat` should clear it on a
   subsequent watchdog tick. **Before the next session open, confirm**
   `runtime/core.sqlite3` `system_state.frozen == 0`; if the freeze
   persists, diagnose why the watchdog recovery is not reaching
   `safe_disable_if_flat` (check the newest `canary_result` reason codes —
   they now include the exception class) rather than clearing it by hand.
3. The nightly capture keeps failing `FOUR_SYMBOL_CAPTURE_INCOMPLETE` and
   weekly is stale (`WEEKLY_EXACT_DATASET_STALE`) for the same IEX
   bar-gap reason as §0.2 — known, separate backlog; do not conflate with
   Task A/B verification failures.
4. Do not edit `docs/STRATEGY_SPECIFICATION.md`,
   `artifacts/research/strategy_specification_v1_manifest.json`, or
   `artifacts/baselines/production_paper_runtime_v9_manifest.json` — the
   amendment chain exists precisely so those stay byte-frozen.

## 4. Appendix — strategy research the parameters came from

Day (ORB on index ETFs): stacked breakout+RVOL+regime filters compound to
near-zero signal frequency on SPY/QQQ/IWM/DIA because index volume is
diversified and IEX undercounts the tape; research guidance is 1-2 hard
filters with RVOL ~1.0-1.3 for ETFs (QuantConnect "Stocks in Play" ORB;
Concretum ORB backtests; orbsetups.com window comparison: 5-min ≈ 53.8% /
15-min ≈ 51.0% / 30-min ≈ 49.4% win rates with opposite R:R ordering).
V1R2 deliberately keeps the 30-minute window and 2:1 target:stop and only
widens RVOL to 1.10 and admits RANGE_BOUND.

Swing (registered SWING_V1): Connors RSI(2) mean reversion — long when
close > SMA200 and RSI(2) < 10 (original research used < 5-10), exit
RSI(2) > 65-70 or close > SMA5; documented 75-80% historical win rate on
index ETFs, no native stop in the original, so the lane adds a 2×ATR(14)
protective stop and a 10-session time stop. Sizing: fixed-fractional
0.40% of equity per trade against the ATR stop distance (research default
0.5-1%, kept conservative for overnight gap risk; stops are planned exits,
not guaranteed fills through gaps). Alternatives worth a later research
lane: 20/50 EMA crossover trend sleeve (ADX > 20-25 chop filter),
Donchian 20/10 or 55/20 with 2N ATR stops. Alpaca mechanics: bracket/OCO
require day|gtc TIF and no extended hours; fractional orders are DAY-only
and non-replaceable; the legacy PDT rule was retired for Alpaca's Intraday
Margin Framework effective 2026-06-04 — verify live behavior against
current docs before relying on either regime.

## 5. Report format

Append `docs/codex/reports/PHASE_7_REPORT.md` covering: status
(COMPLETE/PARTIAL/BLOCKED per task), touched paths, the exact verification
commands run with results, deviations from this plan and why, operator
follow-ups, and the standard safety attestation (paper-only preserved, no
live mode, no gate weakened beyond the registered revisions above, no
secrets logged).

## 6. URGENT — unfrozen recovery deadlock (added 2026-07-30, blocks all trading)

Commit `acf67db` ("Keep verified-flat recovery read-only") deleted the
`_frozen_terminal_flat_verification_authority` construction basis and its
regression test, but the runtime recovery flow still invokes the ARMED stack
factory. Result, observed live 2026-07-29 20:00Z through 2026-07-30 14:2xZ:
controller parked in `OWNER_SCOPED_CANCEL_OR_EXIT_WHEN_REQUIRED`, store
UNFROZEN, ledger fully terminal, account flat — and every watchdog tick
loops `PRIOR_SESSION_RECOVERY_STACK_UNAVAILABLE` (`TrustedRuntimeError` at
`STACK_FACTORY_INVOCATION_BEFORE_REFERENCE`). No arm token is obtainable on
this path and both remaining factory bases require a freeze, so recovery can
never complete and no session can start. The 2026-07-28/29 deadlock is
reproduced in unfrozen form.

Fix requirement (pick one, prefer the first — it matches acf67db's intent):
(a) complete the read-only design: when the run ledger is fully terminal
with zero owned quantity, the verified-flat recovery completion
(startup reconcile, controller transitions to SAFE_DISABLED, lease release)
must run on a READ-ONLY stack and never invoke `create_armed_paper_broker`;
or (b) restore a factory basis for a fully-terminal zero-owned ledger that
applies regardless of freeze state.

Acceptance: from the exact live state above, one watchdog tick during RTH
reaches `SAFE_DISABLED` and the following session preflights normally; plus
a regression test equivalent to the one deleted in `acf67db`, covering BOTH
frozen and unfrozen terminal-flat variants. This outranks Task B and Task C
follow-ups; the bot trades zero sessions until it lands.

### 6.1 Update 2026-07-30 15:00Z — ruled out, and where the fault must be

Landed on `main` (commit `c90a075`): the terminal-flat factory basis is
restored, generalized to any freeze state, non-empty-ledger-guarded, with a
regression test for both variants. A fresh PASSED canary preflight receipt
was also minted at ~14:50Z. The 14:57Z watchdog tick STILL looped
`PRIOR_SESSION_RECOVERY_STACK_UNAVAILABLE`. Therefore the
`TrustedRuntimeError` at `STACK_FACTORY_INVOCATION_BEFORE_REFERENCE` is
raised by a precondition inside the pinned runtime's stack factory that is
neither `create_armed_paper_broker` authorization nor preflight-receipt
freshness. Diagnose by instrumentation, not guesswork: either record the
sanitized exception MESSAGE for code-authored TrustedRuntimeError raises in
the session-engine failure evidence (message strings are code literals, not
provider data), or step the factory preconditions in
`autonomy_runtime.py`'s session-stack composition against the live runtime
state. You have the amendment workflow for the pinned files; use it. The
acceptance criteria in §6 stand unchanged.

## 7. Task D — scheduled off-hours evolution (operator-approved 2026-07-30)

The operator's directive: when it is not a live trading session, the bot
should be learning. Wire the offline evolution arena (`alpaca_bot/evolution`,
commit `4acfa2f`) into the existing off-hours autonomy lanes:

1. **Nightly** (after the existing capture/label finalization completes):
   run a bounded evolution campaign seeded from that day's verified
   content-addressed REAL fixtures — never demo/synthetic data when real
   fixtures exist. Deterministic seed derived from the session date.
   Bounded workers and wall-clock so it can never delay or starve the
   scheduled tasks; skip cleanly with a durable receipt if fixtures are
   missing.
2. **Weekly**: a deeper campaign (larger population/generations) over the
   accumulated fixture library.
3. **Holdout discipline (non-negotiable):** nightly campaigns must NOT
   score against the holdout — train/validation splits only. Only the
   weekly campaign may evaluate holdout, at most once per week, and every
   holdout access is recorded in an append-only ledger. Continuous
   evolution that mines the holdout is the failure mode this constraint
   exists to prevent.
4. **Results:** append-only archive of campaign outcomes and top
   candidates, surfaced read-only on the dashboard/status monitor.
   ZERO promotion authority: an arena winner reaches execution only via
   the existing research-preregistration -> amendment -> canary path.
5. **Safety:** offline, no broker clients, no orders, campaigns run only
   outside regular trading hours, and evolution failures must never block
   the trading lanes (fail closed to a skip receipt).

Scheduling should reuse `autonomy_service`'s existing nightly/weekly lane
mechanics (unpinned) rather than new Windows tasks if feasible.

## 8. Task E — quote-completability in symbol selection (operator, 2026-08-04)

Two consecutive live sessions (2026-08-03, 2026-08-04) terminated NO_TRADE
within the first hour: IWM won the daily candidate lock (its bars are now
gap-repaired per Task C) but its sparse IEX quote stream could not produce
a decision-grade quote inside the five-minute window
(LOCKED_CANDIDATE_EXPIRED_NO_TRADE, DECISION_DATA_MISSING_AT_EXPIRY).
The single-opportunity design then burned the whole day on a symbol that
could anchor but not complete, while SPY never got a turn.

Two changes, both causally clean:

1. **Completability admission at lock time**: a symbol may win the daily
   candidate lock only if a decision-grade-fresh quote (age within
   max_quote_age, spread within max_spread_bps) was causally observed for
   it at or immediately before the lock decision. Record the admitting
   quote's event id in the candidate_causal_lock evidence. A symbol
   without demonstrable quote freshness loses the race to the next
   qualifying symbol.
2. **Data-starved expiry releases the session for one bounded re-scan**:
   when the locked candidate expires specifically for missing/stale
   decision data (never for price- or gate-based rejection), the session
   may unlock once and re-run the universe scan excluding every
   previously locked symbol. At most one re-lock per session; the second
   expiry of any kind is terminal. Preregistration integrity holds: each
   symbol still gets at most one immutable anchor per session, the
   re-lock is recorded with its own evidence chain, and a price-driven
   outcome can never be retried.

Bound files (strategy.py/autonomous_session.py/production_session_engine.py
as needed) go through the next amendment revision. Tests must cover: thin
symbol without fresh quote loses the race to SPY; data-starved expiry
re-locks exactly once and trades the successor symbol; price-based expiry
stays terminal; re-lock evidence chain is complete.
