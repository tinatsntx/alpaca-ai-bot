# Autonomy Ladder V1

## Frozen approval record

```text
POLICY STATUS: FROZEN_V1
APPROVAL ORIGIN: HUMAN_OWNER_PREAUTHORIZED_AUTOMATION
OWNER APPROVAL: "Freeze Autonomy Ladder V1"
APPROVED LOCAL: 2026-07-23T18:07:46.355599-05:00
APPROVED TIME ZONE: America/Chicago
APPROVED UTC: 2026-07-23T23:07:46.355599Z
```

This document preregisters the earned-autonomy policy approved by the owner.
It freezes the stages, evidence gates, risk limits, automatic demotion rules,
and the permitted and prohibited roles of AI before live-money performance is
observed.

This V1 policy is immutable. It may not be silently tuned, weakened, or
rewritten after results are observed. Any proposed change must be registered
as a separately versioned policy and must preserve this V1 record, including
failed and abandoned proposals.

## Present repository boundary

This policy does not activate live-money trading.

```text
PAPER-ONLY SAFETY LOCK: ENABLED
LIVE ORDER ROUTING: FORBIDDEN
LIVE ENDPOINT: ABSENT
LIVE CREDENTIALS: ABSENT AND NOT ACCEPTED
ADAPTIVE CHAMPION: NO_TRADE UNTIL ITS FIXED GATES PASS
```

The existing repository remains paper-only. It must not acquire a live
endpoint, live credentials, a paper/live switch, or live-order authority as a
consequence of this approval. The future live stages below are dormant policy
definitions. Reaching `LIVE_CANARY_ELIGIBLE` is an evidence result, not an
order-routing capability.

Before any future live order can exist, the owner must manually create and
fund a dedicated live account, obtain its API credentials, and complete a
separate secure live-account enrollment flow that does not yet exist. Live and
paper credentials and runtimes must be isolated. Enrollment is the one-time
authorization boundary; it does not waive any gate or limit in this policy.

## Governing principle

Autonomy is earned in small, reversible stages. Promotion requires complete,
immutable evidence satisfying every preregistered gate. A missing, stale,
ambiguous, conflicting, or failed requirement is a failure to promote.

After the future live account is separately enrolled, promotion, demotion,
scaling, and shutdown may operate without recurring owner approval, but only
through deterministic evaluation of the frozen gates in this document. AI may
participate in research and may recommend or veto promotion; it may not
override a failed hard gate, increase a limit, or grant itself authority.

Authority must decrease faster than it increases.

## Frozen autonomy ladder

All percentages are percentages of current account equity. Exposure is gross
market exposure. Position and trade limits are hard maximums, not targets.

| Stage | Minimum advancement evidence | Maximum authority |
|---|---|---|
| `NO_TRADE` | Starting state, or any failed, missing, stale, ambiguous, or demoted gate | Research only; no strategy order authority |
| `LIVE_SHADOW` | Historical Gate 1 passes | Receive real-time inputs and produce timestamped hypothetical decisions only; no broker writes |
| `PAPER_CANARY` | At least 20 consecutive planned shadow sessions, at least 100 eligible terminal decisions, and every historical and shadow gate passes | Paper only; maximum 0.10% risk per trade, 2% gross exposure, and one open position |
| `PAPER_STANDARD` | At least 20 clean paper-canary sessions, at least 30 retained closed owner-scoped trades plus retained `NO_TRADE` sessions, and every inherited V8 canary-completion clause passes | Paper only; maximum 0.25% risk per trade, 5% per-position notional, 10% gross exposure, 0.50% total open risk, and two open positions |
| `LIVE_CANARY_ELIGIBLE` | At least 40 total clean paper sessions comprising at least 20 canary and at least 20 standard sessions, at least 100 completely reconciled paper trade lifecycles, and every strategy and paper gate remains valid | Eligibility result only; no live credentials, live endpoint, or live orders |
| `LIVE_MICRO` | `LIVE_CANARY_ELIGIBLE` remains valid and the owner has manually enrolled the dedicated live account and isolated credentials in a separately implemented future secure live runtime | Fixed ETF universe only; maximum 0.01% risk per trade, 0.25% per-position and gross exposure, 0.01% total open risk, 0.05% hard daily loss, one open position, one round trip per session, and the lesser of $25 or 0.25% of equity per order |
| `LIVE_CANARY` | At least 20 clean live sessions and at least 20 completely reconciled live trade lifecycles since `LIVE_MICRO` activation, and every continuing gate passes | Fixed ETF universe only; maximum 0.025% risk per trade, 0.50% per-position and gross exposure, 0.025% total open risk, 0.10% hard daily loss, one open position, and one round trip per session |
| `LIVE_BOUNDED` | At least 60 cumulative clean live sessions and at least 70 cumulative completely reconciled live trade lifecycles, and every continuing gate passes | Fixed ETF universe only; maximum 0.05% risk per trade, 1% per-position notional, 2% gross exposure, 0.10% total open risk, 0.25% hard daily loss, two open positions, and two round trips per session |
| `LIVE_AUTONOMOUS_CEILING` | At least 120 cumulative clean live sessions and at least 170 cumulative completely reconciled live trade lifecycles, and every ceiling gate passes | Fixed ETF universe only; maximum 0.10% risk per trade, 2% per-position notional, 4% gross exposure, 0.20% total open risk, 0.50% hard daily loss, two open positions, and three round trips per session |

No automated promotion may exceed `LIVE_AUTONOMOUS_CEILING`. More risk,
exposure, positions, instruments, leverage, shorting, overnight authority, or
trading frequency requires a new preregistered policy. Evidence earned under
one universe, strategy, cost model, or authority level does not silently
transfer to a materially different one.

The fixed ETF universe for this V1 ladder is exactly `SPY`, `QQQ`, `IWM`, and
`DIA`, traded long-only by `ORB_30M_EXPIRY_5M_V1`. The dynamic catalyst
watchlist and the fixed 30-stock IEX capture cohort remain research/capture
inputs only and receive no paper or live execution authority from this policy.
All live stages use official regular market hours, require flat positions by
the official close, and forbid extended-hours orders, overnight holdings,
leverage above `1.0x`, and shorting.

## Exact counting and evidence semantics

A `clean session` is one completed official regular session whose immutable
report is content-addressed and complete; uses the unchanged strategy,
universe, risk, cost, feed, and policy hashes; accounts for every planned
symbol/session denominator; has at least 99% planned-minute data coverage and
at least 99.5% fresh decision-grade quote coverage; has zero unresolved data,
causality, duplicate, ownership, endpoint, credential, risk, reconciliation,
or integrity violations; and ends with every owned order, intent, and position
in its expected terminal state. A `NO_TRADE` session may be clean.

A `completely reconciled trade lifecycle` has an immutable owner-scoped intent
and client identity, every broker acknowledgement and state transition
available to the runtime, a terminal entry state, a terminal owned exit or
cancellation state, exact local/broker agreement, and no unresolved or
unowned quantity. A rejected or canceled entry counts only when its terminal
state and zero residual ownership are proven. One lifecycle may be counted
once and only in the authority stage in which it occurred.

Session and lifecycle counts are cumulative from activation of the exact
strategy, universe, cost model, feed policy, risk policy, and ladder hashes.
Changing any of those bindings resets all affected promotion counts to zero
and requires a separately registered trial. Paper observations never count as
live observations, shadow observations never count as paper lifecycles, and
broker-plumbing validation never counts as strategy evidence.

Every evaluation input must be finite, internally consistent, at or before the
evaluation timestamp, independently content-addressed, and reproducible. The
latest completed-session bundle and its reconciliation must be no older than
the most recent planned official session. Future account-status, restriction,
buying-power, endpoint, credential-scope, lease, and flat-state preflight used
for a live transition must be observed within 15 minutes before that
transition. Missing timestamps, hashes, denominator records, or required
values fail closed.

Every evidence bundle must also bind the exact strategy-specification,
universe, cost-policy, feed-policy, V8 risk-policy, ladder-policy, and current
stage-activation identities. Count lineage, the most recent planned-session
identity and close, the latest immutable session report, and the latest
reconciliation must each have role-specific hashes. A separately trusted
evidence authority must attest those bindings and their freshness. Merely
rewriting a wrapper timestamp or recomputing a caller-controlled hash cannot
refresh an older underlying observation. This repository's ladder evaluator
is classification-only and does not itself supply that independent evidence
authority.

The operational-health observation, official-calendar evidence, complete
daily-loss state, drawdown-recovery state, and any anomaly report must also
have role-specific source hashes. Operational health is bound to the current
stage and must have been observed within the preceding 15 minutes. The four
general health inputs -- account status, buying power, intraday margin, and
credential-scope isolation -- fail closed at every stage. Future live-account
enrollment and live-preflight fields remain target-scoped until `LIVE_MICRO`
is current; once a live stage is current, its live account, endpoint,
isolation, lease, flat-state, order, intent, and reconciliation checks are
immediate hard-health requirements.

### Exact receipt-chain continuity

Every valid evaluation belongs to one immutable chain identified by
`chain_id`, an integer `chain_sequence`, an authoritative head receipt hash,
and a source-bound continuity checkpoint.

- The only trusted genesis is `NO_TRADE` with sequence `0`, a zero
  authoritative-head sentinel, and no previous receipt.
- Every non-genesis evaluation requires the complete prior
  `TransitionReceipt` object. Supplying only its hash is forbidden.
- The prior receipt must verify its own content hash, policy hash, chain ID,
  stage, evaluation time, and zero-capability posture.
- The next sequence must equal the prior sequence plus one, the authoritative
  head must equal the prior receipt hash, the prior resulting stage must equal
  the new current stage, and the prior evaluation may not postdate the new
  evidence or evaluation.
- A receipt whose continuity failed is classification evidence only. It may
  not become a later authoritative head.

Every receipt is content-addressed and its constructor rejects any true
runtime-activation, broker-write, order-submission, or live-route capability
flag. Receipt continuity therefore records policy state; it never grants
execution authority.

### Exact V8 projected-loss calculation

Before any new entry, the evaluator calculates the nonnegative currency
amount:

```text
projected_daily_loss_before_entry =
    realized_loss_amount
  + unrealized_loss_amount
  + total_account_open_risk_amount
  + pending_order_risk_amount
  + execution_cost_reserve_amount
```

All five components, the projected total, and
`OFFICIAL_SESSION_START_EFFECTIVE_EQUITY` are typed, content-addressed, and
source-bound. The calculation and threshold multiplication are deterministic
and independent of a caller's Decimal arithmetic context. A hard breach is
inclusive:

```text
projected_daily_loss_before_entry
    >= daily_loss_risk_equity * stage_hard_daily_loss_fraction
```

A hard breach writes the official session ID, source evidence hash, and
official close timestamp into the receipt. Every later valid receipt carries
that lock until the exact official close; omitting the prior receipt, changing
the session, or changing the close cannot clear it. At `PAPER_STANDARD`, the
inclusive `0.0075` soft threshold blocks the current new entry but does not
create the hard session latch. The `0.0100` hard threshold remains controlling.

## Gate 1: historical strategy evidence

Before `LIVE_SHADOW`, every Gate 0 and Gate 1 clause in the immutable
`strategy-edge-gates-v1` criteria must pass. The following numerical
requirements are conjunctive, not a summary that may replace those inherited
clauses:

- At least 60 chronological out-of-sample market sessions.
- At least 20 sessions kept untouched until final testing.
- At least 120 independent symbol/session opportunities.
- At least 30 completed hypothetical trades under base, stressed, and severe
  cost assumptions.
- Positive net expectancy under every cost assumption.
- A positive multiplicity-adjusted one-sided 95% day-block-bootstrap lower
  bound for stressed all-opportunity expectancy.
- A positive one-sided 95% lower bound for paired stressed daily incremental
  P&L versus the registered price-only parent.
- Stressed performance above the 95th percentile of all 1,000 registered
  matched-random-entry seeds.
- Profit factor of at least 1.20 under base costs, at least 1.10 under stressed
  costs, and greater than 1.00 under severe costs.
- Maximum stressed drawdown no greater than 5%.
- The candidate is not dominated by either buy-and-hold or the registered
  mean-reversion baseline; `NO_TRADE`, price-only/momentum, and matched-random
  comparisons pass their exact registered tests.
- No single session contributes more than 20% of positive stressed P&L, the
  top five sessions contribute no more than 60%, and no symbol contributes
  more than 60%.
- Stressed P&L remains positive after removing the best session.
- Every slice having at least 15 candidate trades has profit factor at least
  0.80, and at least two independent registered regime slices have positive
  stressed expectancy.
- The false-positive-rate upper bound, two- and three-event latency tests, and
  every fixed fill/reject/partial assumption pass exactly as registered.
- At least 80% of valid one-at-a-time parameter perturbations and the median
  perturbation retain positive stressed expectancy.
- No post-result changes to parameters, filters, thresholds, universe, stops,
  targets, expiry, cost assumptions, or evaluation rules.

Win rate, one trade, one ticker, one favorable period, AI confidence, and paper
profit alone are not qualifying evidence.

## Gate 2: real-time shadow evidence

Before `PAPER_CANARY`, all of the following must pass:

- At least 20 consecutive planned live-shadow market sessions.
- At least 100 eligible terminal decisions, including trades and explicit
  `NO_TRADE` decisions.
- At least three fixed-universe symbols represented.
- 100% deterministic replay agreement.
- At least 99.5% fresh decision-grade quote coverage.
- At least 99% planned-minute market-data coverage.
- Decision-processing latency p95 no greater than 2 seconds and p99 no greater
  than 5 seconds.
- Three successful forced interruption and restart/recovery drills.
- Positive expectancy under stressed and severe execution assumptions.
- Positive paired stressed daily incremental expectancy versus the registered
  price-only parent.
- Every shadow slice with at least 15 candidate trades has profit factor at
  least 0.80, and the historical concentration tests remain satisfied on the
  combined evidence.
- Zero missing decisions.
- Zero duplicate opportunities.
- Zero unresolved data gaps.
- Zero credential disclosures.
- Zero broker clients, broker order IDs, order submissions, cancellations,
  replacements, or position mutations in shadow mode.

## Gate 3: paper execution evidence

Promotion from `PAPER_CANARY` to `PAPER_STANDARD` inherits the stronger V8
canary-completion gate. All of the following must pass:

- At least 20 clean completed regular paper-canary sessions.
- At least 30 retained observations consisting only of closed owner-scoped
  paper trades and retained explicit `NO_TRADE` sessions.
- Complete immutable reports for every counted session.
- Zero unresolved integrity violations.
- Zero canary hard-daily-limit breaches.
- The deterministic strategy specification is unchanged.
- Paper results and stressed-shadow results remain separately reported.
- The known paper broker lifecycle remains validated.
- The live endpoint remains absent and unreachable.
- Every historical and shadow gate remains valid.

Promotion from `PAPER_STANDARD` to `LIVE_CANARY_ELIGIBLE` requires all of the
following:

- At least 40 total clean paper sessions, comprising at least 20 canary and at
  least 20 standard sessions.
- At least 100 completely reconciled owner-scoped paper trade lifecycles.
- Zero duplicate orders.
- Zero unowned orders or positions.
- Zero unresolved intents.
- Zero unexplained reconciliation differences.
- 100% owner-scoped exits.
- Zero risk-limit violations.
- Zero endpoint violations.
- Three successful mid-position interruption and restart/recovery drills.
- No single symbol contributes more than 40% of positive net paper results.
- Net paper results remain positive after removing the three best sessions.
- Every historical, shadow, and canary-completion gate remains valid.

Paper fills prove broker plumbing and operational behavior. They do not, by
themselves, prove strategy edge or live execution quality.

The inherited V8 paper caps remain unchanged:

| Stage | Risk/trade | Position notional | Gross exposure | Total open risk | Hard daily loss | Soft daily loss | Positions |
|---|---:|---:|---:|---:|---:|---:|---:|
| `PAPER_CANARY` | `0.0010` | `0.0200` | `0.0200` | `0.0010` | `0.0025` | none | 1 |
| `PAPER_STANDARD` | `0.0025` | `0.0500` | `0.1000` | `0.0050` | `0.0100` | `0.0075` | 2 |

Both paper stages reserve 10% of buying power, cap leverage at `1.0x`, use the
single `US_EQUITY_INDEX` cluster, and remain long-only, regular-hours-only,
and flat overnight. The risk denominator remains
`ACCOUNT_EQUITY_NOT_BUYING_POWER`, sizing remains
`FIXED_FRACTIONAL_STOP_RISK`, and any optional one-time paper risk-capital
ceiling may only reduce effective risk equity.

## Continuing gates for every live advancement

`LIVE_CANARY_ELIGIBLE` may advance to `LIVE_MICRO` only after the separately
implemented future live runtime proves all of the following: the dedicated
live account was manually enrolled by the owner; live and paper accounts,
credentials, databases, leases, and processes are isolated; credential scope
is the minimum required; the account is unrestricted and flat; buying power is
positive; open orders and unresolved intents are zero; the latest
reconciliation is exact; the fixed live endpoint is proven; and every prior
gate remains valid. This repository has none of that capability, so this
transition is structurally unavailable here.

Promotion from `LIVE_MICRO` to `LIVE_CANARY` requires:

- At least 20 clean live sessions and 20 completely reconciled live trade
  lifecycles since `LIVE_MICRO` activation.
- Positive live net expectancy under stressed and severe cost assumptions.
- A strictly positive one-sided 95% day-block-bootstrap lower bound for
  stressed live expectancy.
- Stressed live profit factor at least 1.10.
- Live maximum drawdown no greater than 0.50%.

Promotion from `LIVE_CANARY` to `LIVE_BOUNDED` requires:

- At least 60 cumulative clean live sessions and 70 cumulative completely
  reconciled live trade lifecycles.
- Positive live net expectancy under stressed and severe cost assumptions.
- A strictly positive one-sided 95% day-block-bootstrap lower bound for
  stressed live expectancy.
- Stressed live profit factor at least 1.10.
- Live maximum drawdown no greater than 1.00%.

Promotion from `LIVE_BOUNDED` to `LIVE_AUTONOMOUS_CEILING` requires:

- At least 120 cumulative clean live sessions and 170 cumulative completely
  reconciled live trade lifecycles.
- Positive live net expectancy under stressed and severe cost assumptions.
- A strictly positive one-sided 95% day-block-bootstrap lower bound for
  stressed live expectancy.
- Stressed live profit factor at least 1.20.
- Live maximum drawdown no greater than 2.00%.

Every one of those three live promotions also requires all of the following:

- No single session contributes more than 20% of positive net live P&L, the
  top five sessions contribute no more than 60%, and no symbol contributes
  more than 40%.
- Net live P&L remains positive after removing the three best sessions.
- Zero duplicate orders, unowned orders or positions, unresolved intents,
  unexplained reconciliation differences, ownership violations, endpoint
  violations, credential-scope violations, or hard-risk violations.
- 100% owner-scoped exits and exact terminal local/broker agreement.
- Observed live slippage, latency, reject, cancel, and partial-fill outcomes
  remain within the preregistered severe-cost envelope.
- Current account status, restrictions, buying power, flat state, intraday
  margin, endpoint, credential scope, and reconciliation checks pass using the
  freshness rule above.
- Every earlier evidence gate remains current, intact, content-addressed, and
  reproducible.

## Initial live constraints

The following constraints apply at `LIVE_MICRO` and remain in force at later
live stages unless the ladder specifies a stricter numerical limit:

- Long-only equities.
- Official regular market hours only.
- No overnight positions.
- No leverage.
- No shorting.
- One open position maximum at `LIVE_MICRO`.
- One round trip per session at `LIVE_MICRO`.
- Maximum order notional is the lesser of $25 or 0.25% of account equity at
  `LIVE_MICRO`.
- Maximum risk per trade is 0.01% of account equity at `LIVE_MICRO`.
- Maximum total gross exposure is 0.25% of account equity at `LIVE_MICRO`.
- Hard daily loss limit is 0.05% of account equity at `LIVE_MICRO`.
- Any ownership, reconciliation, data, margin, credential-scope, or endpoint
  anomaly immediately disables new entries.

The complete live risk matrix is frozen below. Decimal values are fractions of
equity; for example, `0.0001` is `0.01%`.

| Stage | Risk/trade | Position notional | Gross exposure | Total open risk | Hard daily loss | Positions | Round trips/session | Order notional |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `LIVE_MICRO` | `0.0001` | `0.0025` | `0.0025` | `0.0001` | `0.0005` | 1 | 1 | lesser of `$25` or `0.0025` equity |
| `LIVE_CANARY` | `0.00025` | `0.0050` | `0.0050` | `0.00025` | `0.0010` | 1 | 1 | `0.0050` equity |
| `LIVE_BOUNDED` | `0.0005` | `0.0100` | `0.0200` | `0.0010` | `0.0025` | 2 | 2 | `0.0100` equity |
| `LIVE_AUTONOMOUS_CEILING` | `0.0010` | `0.0200` | `0.0400` | `0.0020` | `0.0050` | 2 | 3 | `0.0200` equity |

For the fixed single-cluster ETF universe, cluster notional and cluster open
risk may not exceed the stage's total gross-exposure and total-open-risk caps.
Every live stage retains the `0.90` buying-power reserve,
`ACCOUNT_EQUITY_NOT_BUYING_POWER` risk denominator, and
`FIXED_FRACTIONAL_STOP_RISK` sizing method.
The lesser of every applicable order, position, cluster, exposure, open-risk,
buying-power-reserve, and daily-loss limit always controls. No stage may
bypass account, ownership, data-quality, reconciliation, or daily-loss
controls.

The effective order cap is calculated directly from account equity:
`LIVE_MICRO` uses the lesser of `$25` and equity times `0.0025` (the crossover
is exactly `$10,000` equity); `LIVE_CANARY`, `LIVE_BOUNDED`, and
`LIVE_AUTONOMOUS_CEILING` use equity times `0.005`, `0.010`, and `0.020`,
respectively. Each order cap is independently constrained by the stage's
position and gross-exposure ceilings.

## Automatic promotion

A promotion decision must be:

1. Calculated from immutable, content-addressed evidence.
2. Reproducible by deterministic code using this frozen policy.
3. Supported by complete source lineage and exact stage-specific sample counts.
4. Recorded with the prior stage, proposed stage, evaluated metrics, evidence
   hashes, policy version, decision timestamp, and all pass/fail results.
5. Rejected when any required value is missing, stale, non-finite, ambiguous,
   internally inconsistent, or below threshold.
6. Limited to one adjacent stage at a time.

AI analysis may recommend promotion or veto it for a documented anomaly. AI
analysis cannot convert a failed deterministic gate into a pass. The governor
must never tune a criterion after seeing results or selectively discard losing
trials, sessions, decisions, orders, or fills.

The V1 evaluator is a pure classification component: it accepts immutable
evidence, evaluates hard-health and demotion rules first, and returns the
retained, promoted, or demoted stage plus every criterion result. It has no
broker, endpoint, credential, order, scheduler, deployment, or source-control
capability. In this repository every transition receipt must state broker
writes disabled, live route unavailable, live activation not granted, and
orders authorized equal to zero. A future isolated governor may apply a
passing receipt only after its separately preregistered runtime and enrollment
controls exist; the evaluator itself never applies authority.

Every receipt must retain the requested target separately from the resulting
stage, the exact evaluated metric snapshot, every applicable criterion and its
pass/fail result, source and binding hashes, the official evaluation-session
identity and close, any active entry-lock session, the prior receipt and
authoritative-head hashes, the continuity checkpoint, any active drawdown
episode, and the effective risk multiplier. Before applying precedence, the
evaluator records unique criterion results for every applicable continuity,
integrity, hard-health, paper and live drawdown, rolling-performance,
degradation, drawdown-recovery, hard and soft daily-loss, risk-multiplier,
requested-target, anomaly-veto, required-field, and target-gate rule. The
selected reason summary does not replace those complete criterion results.

## Automatic demotion and shutdown

Demotion does not require completion of a promotion-sized sample. The
following rules act immediately and are evaluated before promotion:

- Any unknown order, unexplained position, ownership violation,
  reconciliation violation, hard-risk violation, credential-scope violation,
  or paper-versus-live endpoint uncertainty returns authority directly to
  `NO_TRADE` and disables new entries. It emits the pure
  `EXIT_PROVEN_OWNED_EXPOSURE_ONLY` recommendation only when the evidence
  separately proves owned exposure. False or missing ownership proof emits no
  exit recommendation. A recommendation never authorizes a cancellation,
  replacement, exit, position mutation, or other broker write.
- Reaching the stage's hard daily loss limit stops entries for the remainder
  of the official session without automatic same-day reactivation.
- For live stages, reaching or exceeding the stage drawdown limit demotes
  exactly one stage using this mapping:
  `LIVE_MICRO -> LIVE_CANARY_ELIGIBLE`,
  `LIVE_CANARY -> LIVE_MICRO`,
  `LIVE_BOUNDED -> LIVE_CANARY`, and
  `LIVE_AUTONOMOUS_CEILING -> LIVE_BOUNDED`.
- For paper stages, the inherited V8 drawdown rules remain controlling: at or
  above 2% drawdown apply a `0.50` risk multiplier; at or above 3% block new
  entries and open a receipt-carried recovery episode; and at or above 5%
  return to `NO_TRADE`. The recovery episode remains latched even if the
  instantaneous drawdown later falls below 3%. It clears only after five
  distinct, strictly later, source-attested clean reconciled closed-session
  IDs have been appended in chronological order and the current drawdown is
  below 3%. Reset, truncation, duplication, reordering, same-session credit,
  or advancement outside paper operation fails closed. The episode state is
  carried on every outcome, including stronger demotions.
- Once at least 10 matured live lifecycles exist, the rolling performance
  window is the most recent 30 matured live lifecycles, or every lifecycle
  since the current stage activated when fewer than 30 exist. Net expectancy
  less than or equal to zero or profit factor below 1.00 in that exact window
  returns the strategy directly to `LIVE_SHADOW`. Profit factor with positive
  gross profit and zero gross loss is treated as positive infinity for this
  demotion test only; all other undefined or non-finite values fail closed.
- Missing, stale, corrupted, conflicting, or unverifiable evidence results in
  `NO_TRADE`.
- A degraded session is one with planned-minute coverage below 99%, fresh
  quote coverage below 99.5%, replay agreement below 100%, any unresolved data
  gap, decision-processing latency p95 above 2 seconds, or p99 above 5
  seconds. Three consecutive degraded sessions demote exactly one stage using
  this mapping:
  `LIVE_SHADOW -> NO_TRADE`,
  `PAPER_CANARY -> LIVE_SHADOW`,
  `PAPER_STANDARD -> PAPER_CANARY`,
  `LIVE_CANARY_ELIGIBLE -> PAPER_STANDARD`,
  `LIVE_MICRO -> LIVE_CANARY_ELIGIBLE`,
  `LIVE_CANARY -> LIVE_MICRO`,
  `LIVE_BOUNDED -> LIVE_CANARY`, and
  `LIVE_AUTONOMOUS_CEILING -> LIVE_BOUNDED`.
- Any material feed failure that makes causal reconstruction or exact
  denominator accounting impossible returns directly to `NO_TRADE`.
- Any account-status, restriction, buying-power, intraday-margin, lease, or
  preflight anomaly returns directly to `NO_TRADE` and disables new entries.
- A hard safety violation returns directly to `NO_TRADE`; demotion is not
  required to proceed one adjacent stage at a time.

When multiple rules are true, the evaluator records all applicable criterion
results and applies this fixed precedence:

1. Missing, stale, corrupt, conflicting, unverifiable, or binding-invalid
   evidence.
2. Hard safety, ownership, endpoint, account, credential, lease,
   reconciliation, or material causal-feed failure.
3. Paper drawdown at or above 5%.
4. Live stage drawdown, then failed rolling live performance.
5. Three consecutive degraded sessions.
6. Paper drawdown at or above 3% without five later clean reconciled sessions.
7. The official-session hard daily-loss lock.
8. An ordinary single-session data degradation.
9. The paper drawdown risk multiplier at or above 2%.
10. Requested-target validation and promotion evaluation.

A stronger result cannot be masked by a lower-precedence hold or request
error. A hard daily-loss event writes the official session identity into the
receipt and locks new entries until that session's source-attested official
close. A later evaluation must carry that lock even if the instantaneous loss
flag clears; the lock clears at the exact close. A session swap before that
close fails continuity.

Restoring a prior stage after demotion requires fresh evidence satisfying that
stage's complete gate. Prior promotion does not create permanent entitlement.

## Permitted AI and automation roles

AI and automated research systems may:

- Propose new strategies, causal features, models, and parameter trials.
- Register each trial before viewing its results.
- Run chronological historical, live-shadow, and paper comparisons.
- Train bounded challenger models from eligible causal evidence.
- Diagnose drift, data-quality problems, and execution problems.
- Recommend promotion.
- Veto promotion when a documented anomaly invalidates otherwise passing
  evidence.
- Replace a champion with a preregistered challenger only when every fixed gate
  passes.
- Trigger automatic demotion or shutdown when a frozen rule is violated.
- Continue research after a promotion or demotion without receiving broker
  mutation authority.

## Hard prohibitions

AI, runtime automation, strategies, models, and the promotion governor may not:

- Weaken, reinterpret, bypass, delete, or silently tune promotion criteria.
- Discard, rewrite, or conceal failed or abandoned experiments.
- Promote from win rate, paper profit, one ticker, one trade, one favorable
  period, or AI confidence alone.
- Edit production executor code or deploy self-modifying trading code.
- Create, discover, reveal, relocate, rotate, or broaden credentials.
- Add or select a live endpoint.
- Convert a paper account or paper credential into live authority.
- Override a failed hard gate.
- Increase risk, exposure, positions, frequency, instruments, leverage,
  shorting, overnight authority, or the final autonomous ceiling.
- Submit an order in `NO_TRADE`, `LIVE_SHADOW`, or
  `LIVE_CANARY_ELIGIBLE`.
- Use broker fills as alpha labels.
- Treat synthetic, fixture, reconstructed, paper, or AI-generated evidence as
  equivalent to observed live-market execution evidence.
- Modify source, pull, push, merge, auto-merge, or use GitHub as runtime
  authority.

## Frozen data and cost assumptions

Qualifying evidence must use the point-in-time, causal, same-feed market-data
rules bound by Strategy Specification V1. The current execution strategy uses
Alpaca IEX data. Historical IEX evidence remains classified as reconstructed
availability; observed shadow, paper, and future live evidence must retain
provider event time, local receipt time where available, exact feed,
entitlement, source IDs, and source hashes. Mixed feeds, delayed or silently
substituted feeds, unversioned corrections, sequence gaps, future inputs, and
unknown availability fail the affected session. A feed-policy change resets
affected counts and requires a new registered trial.

Every evaluation must score the unchanged `research_conservative_equity_v1`
optimistic, base, stressed, and severe cost scenarios bound by Strategy
Specification V1. Observed adverse-side spread, slippage, latency, partial and
non-fills, rejects, cancellations, fractional-share rounding, and applicable
fees remain included. Observed execution may make the modeled outcome worse;
it may never be substituted to make a frozen model more favorable. A cost
model or fee-policy change requires a separately registered trial.

## Known limitations at freeze

- No qualifying result has yet been evaluated under this ladder.
- `STRATEGY EDGE` remains `NO_EDGE_CLAIM`; paper profit and the historical
  user-confirmed paper trade are not independent edge validation.
- The adaptive champion remains `NO_TRADE`.
- This repository contains no live endpoint, live credential enrollment,
  live-account binding, live execution adapter, or live activation governor.
- The evaluator records classification receipts only and cannot enforce a
  future live transition until a separate preregistered isolated runtime is
  designed, reviewed, tested, and manually enrolled.
- Promotion criteria reduce overfitting and operational risk but do not
  guarantee future profitability or prevent market losses.

## Human boundary after this approval

The owner has preregistered automatic, metric-driven advancement and demotion
under this exact ladder. Repeated human promotion approvals are not required
after a future isolated live runtime has been separately implemented and the
owner has manually completed its one-time live-account enrollment.

The owner remains necessary for actions the program cannot and must not perform:

- Creating and funding the dedicated live account.
- Obtaining live API credentials.
- Entering those credentials through the future secure isolated enrollment
  flow.
- Revoking credentials, closing the account, or adopting a new policy above
  this frozen ceiling.

Until that future implementation and enrollment occur, this repository remains
paper-only and every live stage remains structurally unavailable.

```text
AUTONOMY LADDER: FROZEN_V1
EVIDENCE RESULT: NOT_EVALUATED
CURRENT REPOSITORY AUTHORITY: PAPER_ONLY
ADAPTIVE CHAMPION: NO_TRADE
STRATEGY EDGE: NO_EDGE_CLAIM
LIVE ENDPOINT: ABSENT
LIVE CREDENTIALS: ABSENT_AND_NOT_ACCEPTED
LIVE-MONEY EXECUTION: FORBIDDEN
```
