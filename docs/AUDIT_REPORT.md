# V4 pre-change audit report

## Scope and method

The baseline was a non-Git Windows directory containing nine Python files, one local decision journal, one `.env` file, and one X application credential file. Source, import behavior, dataflow, broker reachability, local ACLs, dependencies, and safe offline harnesses were examined before source modification. No broker, X, model-provider, package-manager, or other live-network request was made.

The sealed pre-change security scan ID is `95822e0c-e68b-4f97-ba9b-6f63fbc4d2ed`; its snapshot digest and sanitized counts are preserved in `artifacts/audits/prechange_security_scan.json`.

## Security findings

| ID | Severity | Pre-change evidence | Outcome |
| --- | --- | --- | --- |
| DED-012 | Medium | `sentiment.py:84-95,116-126` dynamically invoked an unversioned npm package | Removed; runtime package acquisition is statically rejected |
| DED-010 | Medium | `execution.py:113-116,161-175,219-223` permitted zero cash to fall back to margin buying power | Replaced by fixed notional/cash-only risk envelopes |
| DED-008 | Medium | `sentiment.py:223-255 -> agent.py:77-88 -> main.py:88-101 -> execution.py:219-223` gave hostile content/model output order authority | Removed; deterministic strategy originates candidates and the current sentiment integration records counterfactuals while applying `ABSTAIN`/factor 1 |
| DED-014 | Medium | `.env:1-3` contained populated Alpaca/OpenAI credentials under inherited group-readable ACLs | ACL restricted; rotation later operator-confirmed, and Alpaca replacement access authenticated read-only; provider audit-log review remains outside local proof |
| DED-015 | Low | `x application.txt:1-7` contained populated X credentials under inherited group-readable ACLs | ACL restricted; rotation later operator-confirmed; provider audit-log review remains outside local proof |
| DED-016 | Low | `logger.py:18-30` persisted broad account/order/social data to a group-readable journal | Legacy broad logger disabled and journal ACL restricted |

Security scan count: **0 critical, 0 high, 4 medium, 2 low**. These ratings follow the scan's attacker-reachability policy. Additional confirmed trading-safety defects below remain important even where they were not reportable vulnerabilities under that policy.

## Trading-safety and research-integrity findings

| Priority | Finding | Pre-change evidence | V4 treatment |
| --- | --- | --- | --- |
| Critical | A mutable boolean could select a live-capable SDK path | `config.py:4`; `alpaca_client.py:16-21`; `main.py:43` | Permanent exact-host paper guard at configuration, adapter, and transport boundaries |
| Critical | No exact expected account binding or dedicated-account proof | `alpaca_client.py:29-37`; no account allowlist | Enrollment, exact ID comparison, flat/unowned-state gates |
| Critical | Submission had no write-ahead intent, deterministic client ID, or ambiguity recovery | `alpaca_client.py:74-85`; `execution.py:217-240` | Transactional outbox and `submit_unknown` reconciliation-before-retry |
| Critical | No single-writer lease, TTL, ownership ledger, or owner-only shutdown | `main.py:117-123`; no durable execution state | SQLite lease/watchdog, arm expiry, ownership quantities, scoped cleanup |
| High | Position lookup failed open to zero, enabling incorrect buys/sells | `alpaca_client.py:39-46` | Broker read failures block/freeze; never infer flat from an exception |
| High | Non-finite quantities/confidence/prices were not rejected | `execution.py:26-33,52-69,131-175` | Finite decimal validation before every calculation and boundary |
| High | Market data lacked feed identity, quote age, gap, halt, and closed-bar causality | `alpaca_client.py:49-69` | Canonical envelopes, explicit IEX/SIP, freshness/gap gates, causal delay |
| High | Market-hours proof relied on a single broker boolean | `alpaca_client.py:70-72` | Injected official session calendar, early-close handling, clock consistency |
| High | Broad exception handling obscured impossible/ambiguous order states | `execution.py:217-240`; `main.py:117-123` | Explicit state machine, freeze transitions, typed reason codes |
| Medium | Importing a connectivity test contacted Alpaca and printed account data | `test_connection.py:1-21` | Replaced with an offline characterization test |
| Medium | Unversioned model identity and permissive parsing undermined reproducibility | `agent.py:91-142` | Strict schema, requested/resolved identity, prompt hash, redirect quarantine |
| Medium | Naive local timestamps and raw social/account logging reduced replay/privacy integrity | `logger.py:18-30` | UTC envelopes, minimized redacted records, retention classification |

Separate trading-safety/research-integrity audit count: **4 critical, 5 high, 3 medium**. This is a different rubric from the sealed security scan and must not be combined with its severity totals.

## Secret outcome

Credential values were found locally and therefore had to be treated as exposed. Their ACLs were narrowed to the operator, SYSTEM, and Administrators. Provider-side rotation is now `USER_CONFIRMED` through the credential-rotation attestation; that is not the separate, currently absent autonomous-paper acknowledgement. Rotated Alpaca access authenticated in read-only validation. Provider revocation and audit-log review are not independently evidenced by the local software.

## Completion state

The execution-plumbing label is now `PAPER_EXECUTION_PATH_VALIDATED`. After the operator resolved the preserved legacy position, regular-session preflight passed and provider run `pval_20260721T135314Z_09802ddd8d06` proved owned submit/acknowledge, probe cancel, bounded entry fill, exact-owner exit, trade-update plus REST observation, and fresh-process reconciliation to a flat account with zero open orders. No unowned object was modified.

The run also exposed fail-closed integration defects. About two seconds of provider-ahead clock skew originally caused false future/stale rejection; the correction permits at most five seconds of skew while rejecting larger divergence. After the bounded entry filled, the original process stopped with `OwnershipViolation` before creating its exit. The incident-only recovery command re-proved the exact durable run ownership and exited only `0.013410331` SPY before restart validation. This recovery evidence is operational, not strategy evidence.

The deterministic execution policy is `ORB_30M_EXPIRY_5M_V1`, adaptive-model authority remains `SHADOW_ONLY`, registry champion remains `NO_TRADE`, and `STRATEGY_EDGE_VALIDATED` remains false. Live-money execution is structurally forbidden, and no alpha or profitability result is claimed. Historical paper execution remains `USER_CONFIRMED`; post-rebuild paper execution is `VALIDATED`; paper infrastructure is `OPERATIONAL`.
