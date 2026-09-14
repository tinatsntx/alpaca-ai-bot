# Isolated market-data recovery — September 14, 2026

Status: APPROVED STARTUP-ONLY RELEASE; implementation and verification in progress.

The owner requested "fix it" after the current session failed closed following
successful disk/startup recovery. This task is a narrow continuation of the
owner-approved R57 startup repair, not the pending learning/Astra release.
The interactive request began at 2026-09-14T14:24:55Z.

After being explicitly asked to approve a separate startup-only release for the
next eligible session, leaving Astra/learning untouched, the owner replied
"fix it!" at 2026-09-14T14:42:58Z. This authorizes the isolated R61-over-R57
source-lineage successor, full gated verification, direct-main publication of
this startup-only line, exact-SHA CI, and worker-only deployment when the
unchanged cutover gates pass. Do not request this same approval again.

This narrow operator-approved release supersedes the historical lane-only
no-push/source-pin restrictions only for the changes explicitly below. All
paper-only, immutable predecessor, frozen strategy/risk, no runtime Git authority,
no production state-reset and no broker/provider-call restrictions remain.

## Checkout and boundaries

- Isolated candidate: `C:/Temp/aab4-market-recovery-20260914`.
- Baseline: committed startup-only `b315d56e70967f375a1b417e2ffe2c1426c12224`.
- Deployed source remains R56 `5f4870bf467b81e7d666ddb4cc19589a09893da1`.
- Preserve the canonical checkout's R58/R59 and dirty Phase 16 work unchanged.
- R57/r17 and all predecessor artifacts are immutable. Do not reseal or edit them.
- No production data deletion, writable-buffer migration, alternate buffer path,
  session reset, candidate replay, eligibility extension, order or provider call.
- Frozen strategy/risk, paper-only authority, schedules, billing and credentials
  remain unchanged. The approved disk is now 5 GB; RAM remains 2 GiB.

## Local changes and checks

Select only the existing reviewed quarantine-inventory and health corrections
from the four startup source/test files. Preserve full bounded-inventory checks
inside fence/CAS reads. Fix the newly identified SQLite TEXT/BLOB type loss when
aggregating JSON inventory and add a same-process peer-corruption regression.
Preserve valid symbol-only quarantine and terminal diagnosis through cleanup.

Run targeted offline startup, concurrency, tamper, broker-recovery, historical
receipt, SQL/VM-budget and linear-evidence tests; no assertion or limit may weaken.
Use the already installed Python 3.12/pinned checker environment; no package
installation. This host lacks the historical `.venv` path. Tests are synthetic
mechanics evidence, not real-session trading readiness.

## Additive seal and release

- Add `tools/build_runtime_source_successor_r61.py` and its tests.
- Add `artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260914_r61.json`.
  Bind exact immutable R57 as predecessor, all current executable/test/release
  source, and this work order/report; exclude only its own output and the
  established release-manifest cycle. Inherit authority and limits unchanged.
- Update runtime/current pointers, Linux source contract, release/preflight
  references, and their fixtures to R61, retaining explicit historical loaders
  and exclusions. Preserve every predecessor file byte-for-byte.
- The Windows release inventory must admit exact R61 in `autonomy_service.py`.
  The terminal r17 dynamic-source check strictly binds that file before the
  runtime compatibility bridge can run. Add the necessary uniquely identified
  r21-over-r17 companion, replacing only service source bytes and inheriting
  all authority/risk/capture limits unchanged. R61 binds its artifact, external
  pins, builder and tests. Do not rewrite or import canonical r18/r19/r20.
  Seal final service bytes, then r21 and its external admissions, then R61 and
  the established Windows release manifest. Do not bypass terminal verification.
- Use local `main` in this isolated clone; preserve the canonical unpublished
  R58/R59/dirty R60 history unchanged. Never force-push, rebase, amend, drop or
  replace those commits. No PR is requested.
- The existing verifier must accept the exact R61-over-R57 lineage with full
  closure and no relaxed checks. If it cannot, stop and re-ground.
- Run all thirteen existing release checks on final sealed bytes, preserve the
  pre-commit hook, publish the exact validated source, require exact-SHA CI, then
  deploy only the existing worker. Operator cron and Site are unchanged.

## Operational cutover gates

The R57 format deliberately rejects an existing R56 writable buffer. Today's
buffer must not be deleted or migrated to force a cutover. A deployment requires
the established idle window and verified absent next-session buffer.

The startup-only lineage remains separate from R58/R59/Phase 16. No current
failure's exact inner cause is inferred from `ProductionSessionMarketDataError`
or `SessionMarketConflict` alone. No production acceptance or trade is promised.

Record actual verification and remaining blockers in a separate report. No
release or production success is claimed by this work order.
