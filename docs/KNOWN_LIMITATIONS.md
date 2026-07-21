# Known limitations and prioritized backlog

## Current evidence boundaries

1. **Strategy edge is not validated.** The provider-backed paper lifecycle establishes broker plumbing only. No entitlement-correct, promotion-grade multi-session historical dataset or qualifying chronological out-of-sample/shadow result exists. Strategy V1 is a preregistered deterministic paper-canary policy, not an edge claim; the adaptive model remains `SHADOW_ONLY`.
2. **Provider-side rotation is user-confirmed, not independently verifiable by the software.** Working rotated Alpaca credentials authenticated against the enrolled dedicated paper account, but provider revocation and audit-log review remain operator responsibilities.
3. **The provider proof is deliberately narrow.** Run `pval_20260721T135314Z_09802ddd8d06` proved one regular-session SPY probe/cancel, bounded entry fill, exact-owner exit, trade-update/REST observation, fresh-process restart, and final reconciliation. It does not prove profitability, continuous unattended operation, every broker failure mode, another asset/feed, or a standalone full-session live-shadow run.
4. **Host clock health still matters.** The Windows clock was observed about two seconds behind provider time. Validation exposed this as false future/stale rejections. The code now tolerates provider timestamps ahead by at most five seconds while retaining strict checks beyond that bound; it does not replace correct operating-system time synchronization.
5. **Exceptional recovery is not a routine execution path.** The validated entry process failed closed with `OwnershipViolation` before creating its exit intent. The separate recovery command proved an unchanged, uniquely owned position and exited exactly `0.013410331` SPY for that run. It must not be used to initiate trades, adopt manual positions, bypass a failed preflight, or perform account-wide cleanup.

## Research limitations

- No immutable historical dataset was supplied with the original repository. The credential-gated one-session `capture-history` v3 path is implemented and contract-tested, but no Alpaca capture was run. It is intentionally IEX-only; SIP history is not advertised because raw quote volume can exceed its bounded envelope. It uses raw bars, fixed five-second quote buckets across the full official session, and the shared causal rolling-five feature function with full source lineage. It reconstructs availability under a fixed v3 latency assumption and does not add point-in-time universe/corporate-action evidence.
- Opening-range parameters are a preregistered implementation baseline, not a validated alpha claim.
- Historical X data availability and provider terms may limit causal sentiment research. Missing coverage must remain explicit and cannot be imputed favorably.
- X retrieval and model classification are provider-agnostic contracts only. No concrete X or OpenAI runtime adapter is configured, and the current shadow policy records `ABSTAIN` with factor `1` rather than applying a veto or reduction.
- The research, dataset, and deterministic bounded meta-training commands create immutable evidence only. They do not use broker fills as alpha labels or establish edge. Automatic model progression remains impossible without independently verified content-addressed evidence satisfying every fixed governance gate.
- Simple spread/slippage/fill scenarios approximate microstructure; they do not guarantee future paper behavior.
- Minimum session/decision gates necessarily require elapsed market time.

## Operational limitations

- The local SQLite design is intended for one Windows host, not distributed execution.
- The dashboard is loopback-only and read-only. It does not expose order entry, an operational kill-switch action, or an autonomous paper executor.
- Windows autonomous-task definitions may be generated, but no task/service or one-time bootstrap acknowledgment is currently evidenced as installed/enabled.
- The directory was not a Git repository at validation time. A sanitized reconstruction was later committed and accurately tagged; the exact validated archive cannot truthfully share that Git tag because its decision journal is forbidden from source control.
- Runtime GitHub authority is `NONE`; auto-pull, source modification, push, merge, and auto-merge are disabled. Development source is stored in a separate private repository with credential-free offline CI.
- V8 percentage-of-equity values are frozen and wired for ordinary Strategy V1 sizing. Runtime activation remains blocked until the explicit bootstrap, scheduler, fresh causal risk snapshot, and all machine gates pass. The `$25` maximum remains test-only for the isolated broker lifecycle.
- `PAPER_STANDARD` registers an upper limit of two concurrent positions, but the current frozen day-session engine is intentionally stricter: it accepts only the first durable Strategy V1 opportunity for the session, completes or recovers that owner-scoped lifecycle before any later session may scan, and carries no position overnight. The two-position ceiling therefore cannot make this implementation originate a second concurrent entry.
- Provider adapters and installed versions can change behavior. Rerun the complete offline contract suite and a separately authorized bounded paper validation after a material SDK/API change.
- `requirements.lock` pins the complete Windows/Python 3.12 runtime resolution; `requirements-ci.lock` adds the exact development/CI tools. Neither lock includes wheel hashes, so package-index artifact integrity remains dependent on TLS and package-index controls.
- `UNABLE_TO_FLATTEN` may persist during a halt, stale-data condition, market close, broker outage, or ownership ambiguity. The safe policy freezes and preserves evidence instead of touching unrelated state.
- The successful recovery proves the narrow exact-owner recovery envelope once; it is not permission for broad cancellation, account-wide liquidation, or automatic retry after ambiguous ownership.
- Registry pointer transactions recover complete interrupted writes, but a torn final JSONL lifecycle-event append still makes the registry fail closed until an operator repairs the proven final journal record.

## Prioritized backlog

1. Restore and monitor reliable Windows time synchronization; keep the five-second provider-skew bound fail-closed rather than widening it to hide host drift.
2. Review provider audit logs and retire obsolete credential material; rotation remains `USER_CONFIRMED` rather than independently verified.
3. Use the bounded IEX-only capture path to collect reviewed chronological sessions, then add point-in-time universe/corporate-action metadata and test the reconstruction assumptions before calling the data promotion-grade.
4. Run the preregistered offline research and bounded trainer across the required chronological windows; retain every trial and failure and require all leakage, cost, and robustness gates.
5. Complete regular-session zero-submit shadow evidence with explicit feed/session/freshness and terminal invariant proof.
6. Independently accumulate the required out-of-sample sessions, shadow sessions, and eligible decisions before any adaptive challenger can advance or any edge claim is made. Deterministic paper-canary plumbing and strategy-edge validation remain separate gates.
7. Keep the private repository's offline CI, dependency review, secret-safe preflight, and branch rules green before merging substantive changes.
