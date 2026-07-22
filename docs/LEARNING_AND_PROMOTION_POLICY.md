# Learning and promotion policy

## Permitted learner

The learner is a small meta-labeler (bounded logistic form or constrained shallow tree) over an already deterministic price candidate. Its output is one of:

- `ACCEPT` at the parent participation;
- `VETO` to zero;
- `REDUCE` to one of the fixed `0.25`, `0.50`, or `0.75` fractions;
- `ABSTAIN`, which preserves factor `1` and uses the price-only control policy.

It cannot choose or mutate symbol, side, order type, price, exits, time-in-force, risk profile, risk cap, feed, endpoint, account, TTL, or code. It cannot increase participation. In the current `SHADOW_ONLY` integration, the proposed action is retained as counterfactual evidence while the applied action is always `ABSTAIN` at factor `1`; no live candidate is currently vetoed or reduced by sentiment.

## Cadence

- During a session: capture immutable events, score frozen champion/shadow artifacts, journal decisions and counterfactuals, monitor health/drift. No train, mutation, or promotion.
- Target nightly workflow after official close plus finalization delay: leased reconciliation, mature-label finalization, correction-aware dataset rebuild, drift/cost/calibration reports, and bounded job preparation.
- Target weekly or drift-triggered off-hours workflow: immutable snapshot, allowlisted bounded challenger training, chronological/stress evaluation, append all results, and at most one next-state promotion. Drift cannot skip gates.

The current `research` command is a real offline evaluator over one or more immutable replay fixtures. It preregisters one no-model price-control trial, appends the attempt before the result, runs every declared cost scenario through the production strategy/risk/intent path, uses later market observations for exits, and writes a content-addressed report. An optional strict causal sentiment-decision file enables an incremental price-only-versus-sentiment comparison. Paper fills are never labels.

`meta_dataset.py` and `build-meta-dataset` convert supplied immutable sessions into canonical trainer-compatible observations. Sessions must be unique and strictly chronological; predecision feature times and source events are checked; outcome labels finalize only after the deterministic exit horizon and an at-or-after-horizon market event; market-data lineage is hashed; and any immature session rejects the entire dataset. A complete session with no eligible candidate is accounted explicitly and emits no observation; a session with more than one candidate is rejected. This preserves the denominator instead of selecting only trade days. Paper fills are never read. The fixed features are breakout distance, minutes from open, opening-range width, relative volume, and spread. Existing immutable output can be reused only when its bytes match exactly.

The explicit nightly CLI handler can run that builder inside its leased, fenced, idempotent schedule slot when fixtures are supplied. It writes one immutable dataset and mutates no model; without fixtures, that direct CLI shape remains a no-mature-label/no-mutation result. The installed autonomy invoker is a separate preparer around the same job: it may perform bounded GET-only IEX capture for missing fixed-universe inputs, but it finalizes no dataset unless every fixture and manifest verifies. Autonomy holds the only outer research-lane lease and delegates the job body to unscheduled `alpaca_bot.research_worker`; manual CLI scheduling remains unchanged. Fresh slot `2026-07-22T03:59:46Z` completed with one outer scheduler row and zero Nightly broker clients/orders before reaching `MACHINE_EVIDENCE_AUTHORITY_NOT_CONFIGURED`. The completed July 20 set produced `DATASET_FINALIZED_NO_ELIGIBLE_CANDIDATES` with zero observations and four no-candidate sessions; the empty file's SHA-256 verifies and no model, evaluation, or promotion state changed. The path has zero provider-write, broker, order, registry, or promotion authority, and the slot does not prove full autonomy.

The weekly CLI handler can run the offline evaluator inside its leased, fenced, idempotent schedule slot when fixtures and test-window bounds are supplied. With `--observations`, it can instead train exactly the fixed four bounded meta trials; builder-produced datasets use the fixed five-feature schema by default. Both inputs may be supplied in the same slot, producing one research trial plus the four meta trials. The job persists a research-only candidate artifact/report, never calls a provider, never registers that candidate, and never promotes. Weekly with neither fixtures nor observations remains a no-dataset/no-trial result.

`meta_trainer.py` and the explicit `train-meta` CLI implement the permitted bounded logistic learner: strict causal observations, purged chronological train/validation/test splits, normalization learned from the training split only, a fixed four-trial grid and seed, validation-only calibration after selection, grouped model/baseline metrics, append-only attempts, and immutable JSON artifacts. They have no provider, network, registry-promotion, or broker dependency. No qualifying real dataset has been trained. The command writes research evidence only; no CLI or scheduler path automatically registers or promotes its output.

## Artifact format and registry

Artifacts are canonical JSON, never executable serialization. The implemented `ModelManifest` records artifact/model/parent identity; lifecycle and strategy versions; code snapshot and dependency-lock hashes; data/dataset/feature/label lineage; training and validation windows; feed and optional sentiment/provider/prompt/query identity; bounded model family, parameters, seeds, trial and search-space lineage; fold/regime/symbol, uncertainty, stress, multiple-testing, gate and cost evidence; shadow/canary run IDs; approval/risk hashes; library versions; limitations; timestamps; rollback target; schema/format versions; and artifact SHA-256. A separate immutable trial ledger records attempts and failures before results.

Allowed lifecycle:

```text
draft
  -> offline_backtest_passed
  -> deterministic_replay_passed
  -> shadow
  -> paper_canary
  -> paper_champion
```

Terminal/side states are `rejected`, `quarantined`, `rolled_back`, and `retired`. Skipping states is forbidden. A resolved-provider-model mismatch, hash/schema/lineage failure, unsafe path, partial file, or explicit severe-drift decision may reject or quarantine according to its typed path. Missing required promotion evidence rejects the requested transition; it does not silently invent evidence or necessarily mutate the artifact to `quarantined`.

## Promotion gates

Promotion requires all applicable tests plus:

- at least 60 out-of-sample sessions;
- shadow for at least 20 sessions **and** 100 eligible decisions (whichever takes longer);
- at least 10 paper-canary sessions for champion promotion;
- zero safety, ownership, reconciliation, data-lineage, or causality violations;
- positive stressed incremental utility versus the declared parent/control;
- bootstrap/stability/regime/symbol/time/cost-stress and multiple-testing diagnostics;
- current off-hours proof, flat owned state, no owned/unowned open-order conflict, and held exclusive promotion lease.

Promotion and paper activation also require an injected trusted evidence authority that resolves immutable run-report digests independently of caller-supplied receipts. The production/default registry has no self-attestation fallback and therefore fails closed until such an authority is configured.

Lifecycle promotion records an immutable transition; only activation into a paper state may change the future-run pointer. Pointer and audit-event changes are coupled through a durable content-hashed transaction and recovered under the fenced promotion lease when its records are complete. A torn final lifecycle-journal append remains a documented fail-closed/manual-repair limitation. Offline/replay/shadow transitions do not select a champion. An active run pins its artifact, and open positions never transfer models.

## Rollback and drift

The immediate rollback target is always `NO_TRADE`. That demotion is atomic, audited, and lease-protected, but deliberately does not wait for off-hours or flat-account evidence. Restoring a previously verified immutable artifact is a separate future activation that requires fresh authoritative evidence, off-hours/flat/no-order proof, and all applicable gates. The drift analyzer emits recommendations; a production monitor is not yet wired to act on them. Neither drift nor provider output can promote.
