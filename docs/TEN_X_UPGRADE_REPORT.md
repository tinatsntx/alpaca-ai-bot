# 10x runtime upgrade report

## Status addendum 2026-07-27

The calibrated table below is retained as the historical pre-July-24 snapshot. Current runtime
state is **`DETERMINISTIC_CANARY_READY`**: an active session-worker lifecycle and completed
autonomous sessions were observed from 2026-07-24 through 2026-07-27. This corrects the stale
`READ_ONLY_PREFLIGHT` / inactive-worker description only. Adaptive-model authority remains
**`SHADOW_ONLY`**, the adaptive champion remains **`NO_TRADE`**, strategy evidence remains
**`NO_EDGE_CLAIM`**, and live-money execution remains **`STRUCTURALLY_FORBIDDEN`**.

## Calibrated status

| Status | Current evidence |
| --- | --- |
| Windows task set | **INSTALLED** — six enabled tasks under `\AlpacaAdaptivePaperV4\` |
| Paper-only bootstrap | **COMPLETE** — exact acknowledgement recorded once |
| Controller | **`READ_ONLY_PREFLIGHT`** |
| Latest reason | **`OFFICIAL_SESSION_CLOSED`** |
| Session worker | **INACTIVE** — no open-session lease has yet been observed |
| Current execution profile | **`NO_ORDER_AUTHORITY`** |
| Paper-order authority | **DISABLED** |
| Full autonomy | **`NOT_PROVEN`** |
| Nightly historical acquisition | **FOUR_SYMBOL_PROVIDER_VERIFIED** — July 20 complete; exact dataset valid and empty |
| Hybrid session data | **PRODUCTION_WIRED / OFFLINE_VERIFIED** — provider soak pending |
| Weekly evaluation | **INTEGRATED / CONTENT_ADDRESSED_CACHE** — no runtime bundle yet |
| Adaptive-model authority | **`SHADOW_ONLY`** |
| Adaptive champion | **`NO_TRADE`** |
| Strategy edge | **`NO_EDGE_CLAIM`** |
| Live-money execution | **`STRUCTURALLY_FORBIDDEN`** |

This is the honest boundary after the runtime upgrade: installation and
bootstrap are complete, the closed-market control plane is operating, and the
validated paper executor remains preserved behind the fixed gates. A complete
unattended open-session lifecycle and next-session resumption have not yet been
observed.

## Evidence snapshot

- Task/ACL receipt SHA-256:
  `7156d281a96bf0b88fff0eadacbabc493c3df1abf26b446b148fa0ef5eea00b7`.
- Installation recorded at `2026-07-21T23:25:52.703463Z`; exact bootstrap
  acknowledgement recorded at `2026-07-21T23:37:22.447707Z`.
- All six tasks were independently observed enabled and `Ready`. `S4U`,
  `RunLevel Limited`, `IgnoreNew`, three 60-second restart attempts, an
  eight-hour execution limit, the private ACL contract, `paper_only=true`, and
  `live_endpoint_absent=true` are recorded in the installation receipt.
- The installed watchdog has produced a fresh closed-session heartbeat and a
  durable `OFFICIAL_SESSION_CLOSED` result. That receipt used one credentialed
  read-only broker client for control-plane evidence, composed no active
  executor or worker lease, and submitted zero orders.
- The watchdog-managed loopback dashboard returned HTTP 200 at
  `127.0.0.1:8765` and refreshes sanitized artifacts on each request.
- The July 20 content-addressed fixtures for SPY, QQQ, IWM, and DIA all verify,
  and the exact capture receipt records `target_complete=true`. SPY has 390
  contiguous observed bars. DIA has 283 observed plus 107 imputed bars, maximum
  run 6, and 27.43% imputation within the fixed 120/10/30% bounds.
- The exact Nightly dataset is valid but empty: zero observations and four
  no-candidate sessions. That denominator-preserving result caused no model
  mutation, evaluation, promotion, order, or edge claim. Missing hybrid-runtime
  and strategy-edge evidence is reported as missing, never inferred.
- The immutable manual v3 `capture-history` command remains separate from the
  adjacent scalable Nightly transport. DIA provider-validates bounded causal
  gap normalization. July 21 SPY now provider-revalidates the exact-close
  exclusion: 391 provider-response bars produced 390 accepted bars, with one
  exact-close-start bar excluded and receipted. Fixture SHA-256 is
  `97ec8a94d9021a2f83f2bf75ae9129fea9701668521c26252ef344fca9b4f6d7`;
  manifest SHA-256 is
  `bee7e873544a1a0564414c2f10004fc808ec28147a54e3d2f706c8dd88cb371c`.
  The evidence contains 1,606,132 raw quotes, 4,680 selected quotes, 5,843
  events, zero provider writes, and zero orders. The immediately prior
  failed-safe artifact was correctly discarded after a frozen implementation
  file changed during its long read; it was not a provider/data defect.
- The nested research-scheduler self-contention is fixed. Autonomy owns the
  outer service lease and delegates the broker-free body to an adjacent
  unscheduled research worker; manual CLI scheduling is unchanged. Fresh slot
  `2026-07-22T03:59:49Z` completed under one outer scheduler row and reached
  `MACHINE_EVIDENCE_AUTHORITY_NOT_CONFIGURED`. Its content-addressed receipt
  selected the complete July 20 four-symbol session, preserved but excluded
  one partial/future fixture, and recorded zero Nightly broker clients, order
  intents, client order IDs, submissions, cancellations, replacements, and
  position mutations. This does not prove full autonomy.
- Broker-plumbing validation remains separately preserved as
  `pval_20260721T135314Z_09802ddd8d06`. That snapshot proved the bounded
  owner-scoped paper lifecycle and restart reconciliation; it does not prove
  strategy edge or the new continuous runtime.
- Development is on `main`. Runtime GitHub authority remains `NONE`; the bot
  cannot modify source, pull, push, merge, or auto-merge.

The documentation work that produced this report did not read, print, change,
or relocate `.env`, `x application.txt`, API keys, credentials, or private
values.

## Upgrade matrix

| Capability | Implemented | Production integration | Runtime evidence | Remaining proof |
| --- | --- | --- | --- | --- |
| Continuous Session worker | Yes; fixed preparatory progression, long-running engine, fenced 45-second renewable lease | Yes, through the installed `Session` phase path | Closed-session invocation only; no worker expected or active | Eligible open-session startup, renewal, honest `NO_TRADE` or natural lifecycle, close, and next-session resumption |
| Watchdog recovery | Yes; stable due-work identity, atomic claim/fencing, 60-second health bound, fixed recovery worker | Yes; installed startup/five-minute task | Fresh heartbeat and closed-session stand-down/due-work evidence | Controlled worker-loss takeover during an eligible open session without duplicate execution |
| Live dashboard | Yes; loopback-only, request-time sanitized refresh | Yes; watchdog health-check and hidden restart | HTTP 200 observed | Operational soak/uptime observation; it intentionally remains read-only |
| Automatic read-only research | Yes; immutable legacy v3 manual capture plus adjacent 30-minute-chunked IEX GET transport, strict fixture/raw-receipt/bar-normalization verification, stable dataset/cycle/trial IDs, sanitized evidence, and complete-session population filtering | Yes; outer autonomy lease invokes an unscheduled worker; Nightly dispatches the adjacent transport while Weekly consumes only verified immutable complete-session inputs; manual CLI scheduler remains unchanged | July 20 `target_complete=true`; July 21 close boundary provider-revalidated; fresh `2026-07-22T03:59:49Z` slot selected four eligible fixtures, preserved/excluded one partial fixture, completed under one outer row with zero Nightly broker clients/orders, and stopped at `MACHINE_EVIDENCE_AUTHORITY_NOT_CONFIGURED` | Accumulate additional exact chronological sessions; do not turn empty evidence into a candidate, edge claim, or full-autonomy claim |
| Deterministic evaluation bundle | Yes; context arm, `NO_TRADE`, buy-and-hold, price-only, 1,000 fixed-seed random-entry trials, mean reversion, costs and sensitivities; matched-holding-period qualification fails closed until the realized candidate holding vector is bound | Yes; broker-free runner is called by Weekly, publishes immutable verified artifacts, and reuses only identical verified input plus evaluator-source lineage | Offline integration/cache tests only; no persisted installed runtime bundle | Run exact frozen chronological inputs through the installed Weekly task and review the descriptive gate without automatic promotion |
| Hybrid BAR-only IEX stream plus REST repair | Yes; persistent IEX buffer, stream-first facade, bounded supervisor, startup/fallback/reconnect repair, integrity-hashed health pointer | Yes; production Session factory composes one coordinator for session data/risk, streams fixed-universe bars only, and keeps calendar/quotes on REST | Offline production-composition tests only; no installed market-health artifact | Soak open-session startup/freshness/fallback/reconnect/shutdown without forcing a trade |

## Automatic research integrity boundary

Nightly accepts only canonical content-addressed IEX fixture/manifest pairs. It
rejects links and hardlinks, tampering, orphaned or duplicate artifacts,
incomplete pagination, mixed/non-frozen strategy inputs, and inconsistent
lineage. It builds the research population only from complete fixed-universe
session blocks; partial or future blocks remain preserved as evidence but are
explicitly counted and excluded from Nightly and Weekly inputs. The manual v3
`python -m alpaca_bot.cli capture-history` command remains the immutable legacy
path. If a required prior official session is absent,
Nightly instead dispatches the adjacent scalable module for SPY, QQQ, IWM, and
DIA. It uses contiguous 30-minute IEX GET quote chunks under one shared
15-minute deadline per symbol and delegates bars/replay semantics to v3.
Verification requires complete chunk coverage and truthful extended lineage:
raw provider page/count totals, an ordered raw record-hash digest, exact
per-chunk bounds/count/digest receipts, and their aggregate hash. Raw provider
payloads are neither persisted nor printed. Nightly then derives the dataset
identity from the verified chronological inputs.

When Alpaca omits a minute bar for an interval with no eligible OHLCV, the
adjacent transport may create a continuity record only under its bounded causal
contract. The opening minute must be observed; at most 120 total, 10
consecutive, and 30% of session minutes may be imputed; each record uses the
prior close for OHLC, zero volume, a 60-second absence-confirmation delay,
explicit imputed origin, and hashed ancestry. Imputation is never evidence of
no market trades. Replay and evaluation emit `NO_TRADE` when a required
candidate dependency is imputed and forbid imputed executable or outcome marks.
DIA's 107 imputed bars provider-validate this path within all fixed bounds.

The July 21 SPY provider response separately included a bar beginning exactly
at official close. Provider recapture verifies that the adjacent transport
excludes that bar from the half-open session and retains a hashed boundary
receipt: 390 accepted bars from 391 response bars, 1,606,132 raw quotes, 4,680
selected quotes, and 5,843 events. Fixture SHA-256 is
`97ec8a94d9021a2f83f2bf75ae9129fea9701668521c26252ef344fca9b4f6d7` and
manifest SHA-256 is
`bee7e873544a1a0564414c2f10004fc808ec28147a54e3d2f706c8dd88cb371c`;
provider writes and orders are zero. The prior failed-safe artifact records a
mid-read frozen-implementation change and was correctly discarded; it is not
a provider/data failure.

Weekly must re-verify the latest dataset's exact bytes, hash, feature schema,
cutoff, and fixture lineage before handing the same fixture population to the
existing research and bounded meta workflows. Retries reuse stable
content-derived identities. Missing, tampered, or insufficient evidence remains
durable and due; it cannot become success or model authority.

After exact Weekly research/meta evidence succeeds, the workflow publishes and
re-verifies a content-addressed evaluation input manifest and immutable bundle.
It records the input, artifact, bundle, and Gate 0/1 hashes in Weekly evidence;
an identical verified input reuses the retained artifact. The runner makes no
provider call, constructs no broker or executor object, creates no order state,
and cannot promote a model or change `NO_EDGE_CLAIM`.

The current Windows command transport is intentionally capped at 240 fixture
arguments and 24,000 argument characters. The next scale step is a canonical
input-manifest CLI contract, not silent truncation or a larger unsafe command.

## Next eligible-session proof

The next meaningful runtime milestone is one observed regular-session soak:

1. Verify corrected host time, the task/ACL receipt, fresh official calendar,
   account binding, flat/owned broker state, database integrity, and a current
   V8 risk snapshot/percentage-risk decision.
2. Observe the Session task enter the continuous worker, acquire and renew its
   fenced lease, bind the BAR-only hybrid coordinator, establish fresh
   fixed-universe stream evidence, retain REST quote authority, and make the
   Watchdog stand down while healthy.
3. Accept either the frozen strategy's honest `NO_TRADE` result or a naturally
   qualifying paper-only lifecycle. Do not force a signal or use the maximum
   `$25` plumbing command as strategy evidence.
4. If recovery is deliberately exercised, prove one stale-worker takeover,
   exact-owner reconciliation, and no duplicate intent, client order ID, or
   mutation.
5. Prove session close, terminal reconciliation, worker exit, and next-session
   resumption from durable state.
6. Preserve and periodically re-verify the content-addressed July 21 SPY
   fixture/manifest, exact-close receipt, and prior failed-safe integrity
   artifact. Accumulate new chronological sessions without treating this
   successful recapture as edge evidence, automatic promotion, or full-autonomy
   proof.

Until those steps are observed, the calibrated conclusion is:

```text
WINDOWS TASKS: INSTALLED
PAPER-ONLY BOOTSTRAP: COMPLETE
CLOSED-MARKET CONTROL PLANE: OPERATIONAL
OPEN-SESSION AUTONOMOUS SOAK: NOT YET OBSERVED
FULL AUTONOMY: NOT_PROVEN
SCALABLE PROVIDER CAPTURE: JULY20_FOUR_SYMBOL_VERIFIED
FOUR-SYMBOL NIGHTLY: TARGET_COMPLETE
EXACT DATASET: VALID_EMPTY_0_OBSERVATIONS_4_NO_CANDIDATE_SESSIONS
GAP NORMALIZATION: PROVIDER_VERIFIED_WITHIN_FROZEN_BOUNDS
JULY21 CLOSE-BOUNDARY RECAPTURE: PROVIDER_REVALIDATED
AUTONOMY RESEARCH SCHEDULER: SELF_CONTENTION_FIXED_ONE_OUTER_ROW
RESEARCH-PATH ORDERS: 0
ADAPTIVE CHAMPION: NO_TRADE
STRATEGY EDGE: NO_EDGE_CLAIM
LIVE-MONEY EXECUTION: STRUCTURALLY_FORBIDDEN
```
