# R57 startup repair report

Status: IMPLEMENTING / operational acceptance NOT_RUN.

## Initial checkpoint

Owner implementation approval received 2026-09-10. The canonical checkout, remote
main and live Render worker all match R56 commit
`5f4870bf467b81e7d666ddb4cc19589a09893da1`. The clean repair clone contains none
of the 20 modified and 6 untracked Astra files, credentials or mutable runtime.
The initial long-path checkout was moved to a verified short task directory and
its fresh index/worktree restored from HEAD before edits; no user edits were lost.

The worker remains on deployment `dep-dah04uqjnfac73fn8eeg`, auto-deploy disabled,
one 1c-2g instance and the same 1 GiB disk. No production changes were made.

Prior diagnostics established a valid early empty-batch conflict and a semantic
SPY volume revision converted into REST_BAR_FALLBACK_PERSIST_FAILED. A later
comparison is not evidence of when the provider correction arrived. The retained
five-session comparison and all repair tests/release gates are pending.

## Safety attestation at this checkpoint

No gate, cost, test, or limit was weakened. No edge claim is made. No broker orders,
provider model calls, credentials, source seals or production state were changed.
Scoped source amendments will explicitly bind all protected-file changes; they
will not be described as untouched.

## Read-only frequency measurement — 19:54:56 UTC

The approved diagnostic made exactly 20 fixed-origin IEX raw-bar GETs, no broker
or model calls, and zero runtime writes. Before those requests it verified SQLite
quick-check and every retained bar's record and semantic checksums. The five
completed retained sessions were September 2, 3, 4, 8 and 9.

| Date | Overlapping bars | Revised bars | Affected symbols |
| --- | ---: | ---: | --- |
| September 2 | 128 | 0 | none in observed overlap |
| September 3 | 1,366 | 1 | IWM, volume |
| September 4 | 1,303 | 1 | IWM, close and volume |
| September 8 | 1,232 | 1 | IWM, volume |
| September 9 | 423 | 0 | none in observed overlap |

Three of 20 observed symbol-sessions (15%) had a revised bar: 3 of 4,452 overlapping
bars. Every revised original was stream-origin. All 4,452 retained bars had a
matching REST interval; REST also had 2,289 intervals absent from the retained
buffers. This is incomplete historical overlap, particularly September 2 and 9,
not a forecast of full-session quarantine frequency or trading opportunities.
It cannot establish revision arrival times, polling exposure, or the number of
trades quarantine would actually prevent. No measured day lost all four symbols
to revision differences in its retained overlap. Preserve the owner's conservative
session-long quarantine choice; do not infer authority to ignore revisions.

Sanitized diagnostic receipt SHA-256:
`09272801c95e68f0301d0549d48d87f6cc84b327be1c8bbb636788cb3f764a66`.
The full sanitized response, including each bounded response hash, is retained in
the task tool transcript; raw provider responses were not exported or saved.

September 10 scanner receipts both timestamped `13:00:30.538663+00:00` prove
`STARTED / DURABLE_SCANNER_CLAIM` then
`SCANNER_SKIPPED / SCANNER_STABILITY_INPUT_UNAVAILABLE`. They do not prove a scanner
capture child started; no child-exit timestamp is inferred. This is separate from
the hybrid session startup. The earlier health sample showed BOOTSTRAPPING before
REST persistence failed at 18:40:29.024475 UTC, then cleanup at 18:40:31.279626 UTC.
That startup snapshot does not establish a third chronic stream-readiness defect.

## Pre-seal implementation and narrow verification

The app's task record verifies implementation-turn start at
`2026-09-10T19:49:00Z`; that recorded owner-approval turn timestamp is used by the
successor builders. R57 and dynamic r17 are additive; R56/r16 remain immutable.

Implemented startup waiting/retry without an empty head, durable per-symbol
revision quarantine and restart/CAS checks, v3 writable-buffer fencing with
historical v2 receipt verification, cleanup-safe sanitized diagnostics, a
post-quote pre-lock check, and a final durable check after risk/sizing before
entry preparation. Four quarantined symbols terminalize as explicit no-trade.
A revision after lock never selects a replacement candidate; possible owned
exposure continues through the existing recovery-only path. No new broker API,
order authority, quote/provider parameter, model or strategy setting was added.

Actual verification before final sealing:

- 28 focused startup tests passed, including each OHLCV field, Decimal duplicate,
  durable first incident, concurrent readers/writers, missing/tampered inventory,
  unchanged-plan SQL/VM limits, cold current/historical evidence, all-symbol
  terminal no-trade, quote/risk races, missing capability and post-fill recovery.
- 59 existing non-heavy production-engine/evidence tests passed (three existing
  host symlink skips). Existing stream/coordinator tests: 38 passed.
- The unchanged full-session linear-evidence test passed in 26.074 seconds with
  its original SQL, VM-step, source-count and artifact-size limits unchanged.
- Focused coverage: 62 tests passed (one existing host skip), then 14 existing
  engine-coverage tests passed. After the new defensive-path tests, the changed
  production engine has 312/312 covered statements. This is not a full coverage
  gate result; the unchanged repository baseline still applies to the full suite.
- Pinned Ruff 0.15.22 and Pyright 1.1.411 passed the current configured scope.
- 50 existing Site status, relay-security and projection checks passed locally;
  no Site file or deployment was changed. Internal quarantine diagnostics do not
  extend the existing signed status/bar-batch wire contracts.

The full sealed-tree release suite, exact-SHA CI, publication, controlled worker
deployment and next official-session production acceptance remain NOT_RUN at this
source-bound checkpoint. Later release evidence belongs in the external append-only
`outputs/render-startup-20260910-report.md` and hashed verification receipts so this
sealed report is not rewritten after verification. No production success is claimed.

Additional pre-seal checks: the actual immutable R56 `session_market_stream.py`
loaded in an isolated test module rejected a newly created v3 buffer with
`SessionMarketConflict`; its file bytes remained unchanged. No broker or provider
was contacted. The legacy connection checks and historical/current source-binding
coverage module passed 29 tests after routing R56 fixtures to their explicit
historical loader and adding R57 identity, policy and malformed-row cases.

## Final pre-seal review corrections

Independent review identified a bounded-receipt regression in repeated partial
quarantine polling, an entry-check race during reconciliation, and missing durable
health reporting for stream-first quarantine. The first preview was abandoned
before final sealing/publication; its partial gate run is not release acceptance.

The engine now reuses the first decision for the same freshly revalidated durable
quarantine, checks again immediately before the entry-authority call after
reconciliation/context/controller reads, and preserves the quarantine cause in
health for stream, REST and final-entry fence paths. A changed first-quarantine
identity remains terminal. Cold verification now matches the runtime's canonical
JSON-byte requirement. No original bar or authority boundary was relaxed.

All 34 focused startup tests passed after these corrections. The polling test
exercises 2,051 scans with one quarantined symbol, no candidate, and continued
reads of the other three symbols. A separate real-buffer/immutable-receipt test
verifies that the repeated incident has one reference and passes cold receipt
verification. Deterministic reconciliation and risk-context races each produce
zero submissions with the original locked symbol unchanged. Stream-origin health
survives cleanup. Configured pinned Ruff and Pyright both passed again.

The final sealed-tree full gates, exact-SHA CI, deployment and production session
acceptance remain required and are recorded only in subsequent external evidence.

The next preview's affected batch ran 243 tests and exposed three fixture-chain
failures: the existing dynamic-capture fixture copied artifacts only through r16.
Its copy list now includes r17 and the positive test asserts r17's exact path,
byte/content hashes and r16 predecessor, preserving every historical assertion.
That failed preview remains ineligible for sealing; no runtime gate was changed.

The broader full suite identified one additional stale historical-exclusion test:
four explicit expected sets listed through R55 plus the current manifest, omitting
R56 once R57 became current. Each now explicitly includes R56 and retains exact
set equality. Runtime exclusions were already correct. The old run was stopped
after this confirmed failure, preserved as non-acceptance, and the complete R36
loader-coverage module was added to the affected batch before fresh full gates.

## Complete-suite fixture corrections — September 11, 03:07 UTC

The next complete gate finished FAILED, with 3 failures and 32 errors. All 34
service test failure entries traced to the synthetic release-role inventory
omitting R57: the unchanged verifier correctly rejected it before the intended
task/ACL guards. Added the R57 fixture role without removing R56, and extended
the exact presence/removal-rejection test to the new current revision. The
remaining Windows test incorrectly combined the R56 and R57 assertions into one
three-argument assertion; it now independently asserts both required paths.

All 34 previously failing service entries passed in a targeted rerun (32.470
seconds), and the corrected Windows assertion passed. No runtime behavior,
bootstrap verification, historical expectation, or failure-reason assertion was
weakened. Pinned Ruff and diff checks passed for the corrections. A supplemental
format check reports pre-existing formatting throughout the Windows test file;
unrelated reformatting is deliberately outside this correction.

The failed full-suite evidence is retained unchanged. Coverage stopped because
the offline suite failed; its unchanged baseline was not evaluated, so no
coverage regression is inferred. The external release harness now runs the
complete service and Windows contract modules in the affected gate, before
launching the three unchanged full-suite/coverage gates. All thirteen release
gates, exact-SHA CI, deployment and production acceptance remain required.
