# Threat model

## Objective

Make live routing impossible and ensure only a persisted, reconciled, policy-compliant, bot-owned paper intent can reach Alpaca. Keep public social content, provider models, datasets, artifacts, schedulers, and local browser input below the trading authority boundary.

## Assets

- Rotated Alpaca paper credentials and exact dedicated account identity
- OpenAI/X credentials and bounded provider budgets
- Immutable endpoint/risk policy and arm-token state
- Order-intent, idempotency, lifecycle, ownership, and reconciliation truth
- Market feed provenance, availability time, replay causality, and research evidence
- Local journals, datasets, model artifacts, registry pointer, and rollback chain

## Trust boundaries and adversaries

- Hostile public X text and malformed provider/model responses
- Delayed, stale, duplicated, corrected, out-of-order, or unavailable market/broker data
- Upstream dependency publication or delivery compromise
- Lower-privileged local identities and untrusted local browser content
- Duplicate processes, interrupted writes, timeout-after-acceptance, restart races
- Operator mistakes involving mode, account, hours, credentials, symbol, or profile

The operator account and Python interpreter are assumed not already fully compromised. Profitability is outside the security model.

## Abuse cases and controls

| Abuse case | Control |
| --- | --- |
| Configure a live or attacker host | No generic URL; exact paper host constants and adapter transport allowlist; static rejection |
| Reuse credentials against the wrong paper account | Exact expected account ID, restart-required read-only enrollment, dedicated/flat proof |
| Prompt injection chooses or enlarges an order | Raw text delimited and URL-free; strict tool-free classifier; sentiment cannot originate/increase, and the current applied policy is shadow-only `ABSTAIN` |
| Timeout produces duplicate order | Persist intent/client ID first; mark unknown; lookup before retry |
| Second process submits concurrently | Durable executor lease, heartbeat, expiry, and read-only secondary behavior |
| Manual/unowned order is accidentally canceled or sold | Ownership namespace and quantity ledger; unowned state freezes; scoped operations only |
| Stale quote or delayed feed makes an unsafe entry | Exact feed provenance, quote-age/spread/gap/halt gates, official calendar |
| Malicious/tampered model artifact executes code | Canonical JSON only, SHA-256/schema/lineage/allowlist checks; no pickle/joblib |
| Dashboard exposed to a network or CSRF | Loopback-only validation, no permissive CORS, CSP/escaping; the CLI disables controls, while the library's optional kill route requires auth + CSRF |
| Scheduler promotes while market session is active | Exclusive promotion lease, official-hours gate, trusted evidence authority, run-pinned model, and future-run-only paper pointer; nightly datasets and weekly research/meta artifacts remain evidence-only and cannot register or promote |
| Secret or social content reaches logs/artifacts | Structured minimization, key-based redaction, no raw social retention, restricted ACLs |

## Residual risks

Provider-side rotation is operator-confirmed and acknowledged, but provider revocation/audit logs are not independently verifiable by the software. Rotated Alpaca credentials, exact dedicated account identity, regular-session IEX quality, owned submit/cancel/fill/exit, stream/REST state, and different-process reconciliation now have bounded provider proof. Final broker truth was flat with zero open orders, and the lifecycle modified no unowned object.

The validation also exposed residual operational threats rather than erasing them. A roughly two-second provider/local clock difference caused false future/stale rejection until checks were bounded to at most five seconds of provider-ahead skew; larger divergence still fails closed and the host clock should be synchronized. After the owned entry filled, the primary process stopped with `OwnershipViolation`; the incident-only recovery command re-proved exact run ownership and exited only that quantity. This proves the narrow recovery boundary once, not unattended reliability or strategy edge. `NO_TRADE` remains champion, `STRATEGY_EDGE_VALIDATED` remains false, and live-money execution remains forbidden.
