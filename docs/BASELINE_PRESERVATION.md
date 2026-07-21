# Validated Paper-Execution Baseline Preservation

## Result

The paper executor validated by run `pval_20260721T135314Z_09802ddd8d06` is preserved as a content-addressed baseline. The included 53-file set has SHA-256:

```text
6bae0c231b94be1f25f878c3e66ff0e19aeb9e0bffe7489ca7e3f15cb8aa178d
```

The machine-readable manifest is `artifacts/baselines/paper_execution_validated_20260721.json`. Its own SHA-256 at creation is:

```text
ca642aa77d545c3e855f83161e12e07bb5b6a12a388dd70ec435a0c17d891eae
```

The manifest records individual file hashes, lengths, category hashes, the deterministic content-set construction, configuration references, validation reports, legacy evidence, and executor-focused tests. Later research changes do not redefine this baseline; they either continue to match these hashes or are visibly different.

The original manifest remains byte-for-byte immutable. Its companion `artifacts/baselines/paper_execution_validated_20260721_manifest_errata.json` clarifies that the recorded digest used a case-insensitive path sort while retaining each original path's bytes. This clarification changes no listed file hash or aggregate digest.

Because this directory has no Git object store, the exact secret-free 53-file set is also retained as `artifacts/baselines/paper_execution_validated_20260721_source.zip` (SHA-256 `23de7ca07de4f6380b37189ea9bd3cc9a74507042e82ff57e7648b7530fc67b6`, 216123 bytes). Its companion metadata is `artifacts/baselines/paper_execution_validated_20260721_source_archive.json`. Neither `.env` nor `x application.txt` is present in the archive.

## Version-control identity

At validation time, the repository root was not a Git working tree: it had no `.git` metadata and `git rev-parse --is-inside-work-tree` failed. Therefore:

- there is no validated commit SHA to identify honestly;
- no Git release tag can be created in the current directory; and
- the content-set SHA-256 above is the immutable identity substitute for the validated state.

If the operator later establishes Git after an explicit secret audit, the recommended annotated tag is:

```text
paper-execution-validated-v4-20260721-pval-09802ddd8d06
```

That tag should point to one commit whose sealed files exactly match the manifest. It must not be moved or reused. Establishing or publishing a repository is a separate operator-authorized action and was not performed here.

## Preserved validation evidence

The baseline records the following validated facts without claiming strategy edge:

- paper lifecycle run: `pval_20260721T135314Z_09802ddd8d06`;
- validation completion: `2026-07-21T14:06:52.925965Z`;
- validated test baseline: 336 passed, 0 failures, 0 errors;
- paper positions: 0;
- paper open orders: 0;
- unresolved intents: 0;
- unowned objects modified: 0;
- paper execution infrastructure: `OPERATIONAL`;
- paper execution path: `VALIDATED`;
- adaptive champion: `NO_TRADE`;
- strategy edge validated: `false`; and
- live-money execution: `FORBIDDEN`.

The manifest preserves hashes for the lifecycle JSON/Markdown, the validated paper-run status, restart reconciliation status, the historical execution audit, environment/source inventories, the legacy Grok source archive, and the original local decision-journal bytes. The historical NVDA/Grok material remains evidence of historical operation, not independent strategy validation.

## Executor/research boundary

The sealed executor and control surface is:

- `alpaca_bot/broker.py`
- `alpaca_bot/config.py`
- `alpaca_bot/domain.py`
- `alpaca_bot/execution.py`
- `alpaca_bot/paper_execution_validation.py`
- `alpaca_bot/paper_streams.py`
- `alpaca_bot/reconciliation.py`
- `alpaca_bot/safety.py`
- `alpaca_bot/static_guard.py`
- `alpaca_bot/storage.py`

The change-controlled bridge surface is `alpaca_bot/cli.py`, `alpaca_bot/data.py`, `alpaca_bot/market_calendar.py`, and `alpaca_bot/market_data_adapter.py`. These are hashed because they compose or supply the validated execution path, even though some also serve research.

Strategy, research, replay, learning, shadow, datasets, model registry, sentiment, and scheduler modules are deliberately outside the sealed executor set. They may evolve for research, but they may produce only timestamped counterfactual candidates. They must not receive broker mutation authority. A proposed executor change requires a separately reproducible infrastructure defect; strategy underperformance does not qualify.

## Configuration preservation

The configuration schema is pinned by these hashes:

- `alpaca_bot/config.py`: `e86e32e05e4c2a8acace503380c154711d0c5771bb6ecd671d72af3836860eec`
- `.env.example`: `f9f1b719c92ed847196c7534fbf8cb25130c97a3a7dac95ead8e4c50549ad3cc`
- `pyproject.toml`: `a33e85540a72c4eaaf63dd582914c0be07b75e987446ca3482272b88e0889e3b`
- `requirements.lock`: `294d27f9031a218e626e83f9acce04b5b222b2f20356ad66a123a2434484ff05`

The schema references `RuntimeConfig`, `RiskProfile`, and `AccountBinding`. It excludes credentials from printable/hashable runtime configuration. The fixed literal paper origin is `https://paper-api.alpaca.markets`; the order-capable adapter uses literal `paper=True`; endpoint overrides and live routing remain forbidden.

## Private-material handling

`.env` and `x application.txt` both existed before and after this preservation operation. Only existence, byte length, last-write timestamp, ACL protection state, access-rule count, and a one-way hash of each ACL descriptor were inspected. Their file contents were not opened, copied, printed, or hashed by this operation. Their recorded lengths and last-write timestamps did not change.

Both files remain excluded by `.gitignore`. No API key, secret, bearer token, account identifier, credential value, or other private value is present in this report or the manifest. `.env.example` contains placeholders only and is the only environment-shaped file in the content set.

## Baseline verification

To verify the snapshot, parse the manifest, recompute every listed SHA-256 and length, then rebuild each category digest and the 53-file content-set digest using the construction recorded in the manifest. A mismatch means the current file is no longer the validated baseline and must be investigated; it does not authorize silently rewriting the manifest.

The controlling invariants remain: paper-only routing, durable intent before submission, exact-client-ID recovery, owner-scoped cancellation/exits, no account-wide cleanup, regular-hours intraday long-only execution, `NO_TRADE` fallback, manual advancement gates, and live-money prohibition.
