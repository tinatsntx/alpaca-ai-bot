# Git Repository Initialization Audit

Observed at: `2026-07-21T20:41:32Z`

## Result

The project is initialized as a Git repository and connected to the private GitHub repository `tinatsntx/alpaca-ai-bot`. The default branch is `main`; V8 development is isolated on `feat/percent-equity-risk-v8`, independently reviewed, and green in protected CI. It is not yet merged at this observation.

This report is a sanitized source-control audit. It does not contain credential values, provider payloads, order journals, raw market data, or private application text.

## Preserved baseline

| Item | Evidence |
|---|---|
| Sanitized baseline commit | `25e2dfc12b3b18067d4ebcf08ad52b607859458e` |
| Sanitized baseline tree | `5f139ae969a297f99d196055c7388a157a663cb5` |
| Annotated baseline tag | `pval-20260721T135314Z-09802ddd8d06-sanitized-reconstruction` |
| Tag object | `0fadb245094c59b57dbcd3b524937ff4a4abfc52` |
| Validation run represented | `pval_20260721T135314Z_09802ddd8d06` |
| Remote `main` at observation | Baseline commit above |

The tag name and annotation deliberately say **sanitized reconstruction**. It is not an assertion that the tagged tree is byte-for-byte identical to the exact validation archive. The exact 53-file archive was verified separately; prohibited decision-journal material was excluded and Git-governance files were added. Creating an exact-sounding tag for this reconstructed tree would be misleading.

## V8 feature snapshot

| Item | Evidence |
|---|---|
| Branch | `feat/percent-equity-risk-v8` |
| Published feature commit | `71bf8a55140a2fbd585fc5c12ebac365706beac9` |
| Published feature tree | `e40ccf886d54360694d2eb1a286ceacecf01c7d8` |
| Published commit subject | `feat: implement fixed-fractional equity risk controls` |
| Remote branch | Present at the same commit |
| Pull request | Draft PR `#1`, open against `main` |
| Reviewed correction commit | `fe0cf92793859094bb81780525d55f6f83e8ea95` |
| Reviewed correction tree | `d3d4f81eaa702094f2b2c5abbaa1256f9a144a62` |
| Protected CI | `Offline safety CI` run `29866599672`, job `88756293472`, `SUCCESS` |

The correction commit closes the clean-checkout assumptions and the independent critical/high review findings. Its full tracked-files-only checkout passed `559/559` tests locally and in protected GitHub CI. The only local additions at this observation are these three governance audit documents, which are intentionally awaiting their own commit and CI run.

## Tracked-data boundary

The tracked-set query for credential and mutable-state path classes returned only `.env.example`. The real `.env`, `x application.txt`, `logs/`, and `runtime/` exist locally only as ignored paths. No credential value was read to make that determination.

The committed ignore policy excludes these classes:

- `.env` and non-example environment files;
- `x application.txt`, credential directories, and private directories;
- private-key and certificate extensions;
- logs, runtime/state directories, journals, and databases;
- raw market data, provider payloads, broker exports, screenshots, and HAR files;
- local Codex exports and machine-specific material;
- generated paper-run, reconciliation, model, and research payloads unless an exact sanitized file is explicitly allow-listed.

The CI checkout disables persisted Git credentials. The workflow has read-only repository contents permission and receives no Actions secrets or Actions variables.

## Repository preflight evidence

GitHub Actions run `29866599672` executed repository preflight schema version `1` on reviewed correction commit `fe0cf92793859094bb81780525d55f6f83e8ea95`. It scanned `179` candidate files, reported `0` findings, reported no excluded private paths inside the checkout, declared `secret_values_included: false`, and passed in offline mode. The same run completed all dependency, compile, lint, scoped type, `559`-test, static-authority, and deterministic-replay gates successfully.

This project preflight is a deterministic forbidden-path and secret-pattern check; it is not a substitute for GitHub secret scanning or an independent external scanner. GitHub secret scanning is currently disabled and its attempted enablement was unavailable for this repository. That limitation is recorded in the governance audit.

## History limitation

The sanitized baseline commit still contains a local username fragment in three historical evidence documents:

- `artifacts/audits/historical_paper_execution_baseline.json`
- `artifacts/audits/historical_paper_execution_baseline.md`
- `artifacts/baselines/paper_execution_validated_20260721.json`

The published V8 feature commit removes that fragment from the current tree. The baseline commit was not rewritten because its immutable object identity and the accurately qualified reconstruction tag are part of the preservation record. The retained fragment is a machine path, not a credential value.

## Initialization status

`REPOSITORY_INITIALIZED_PRIVATE_BASELINE_PRESERVED`

The repository is initialized and privately hosted. V8 is independently reviewed and the required CI check is green; the remaining source-control gate at this observation is PR finalization and merge. GitHub governance details and the exact platform limitations are in `docs/audits/github_governance.md`.
