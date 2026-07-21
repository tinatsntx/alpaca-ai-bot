# Private GitHub Governance Audit

Observed at: `2026-07-21T20:41:32Z`

Repository: `https://github.com/tinatsntx/alpaca-ai-bot`

## Current result

The GitHub repository is private and `main` is protected. V8 remains in draft PR `#1`; it has not been merged at this observation. The required `offline-verification` check is **green** on the independently reviewed correction commit, so the present status is:

`PRIVATE_GOVERNANCE_CONFIGURED_CI_GREEN_AWAITING_MERGE`

No GitHub setting was changed during this independent read-only audit.

## Repository and branch controls

| Control | Current state |
|---|---|
| Repository visibility | `PRIVATE` |
| Default branch | `main` |
| Required pull-request workflow | Configured on `main` |
| Required status check | `offline-verification` |
| Require branch up to date before merge | Yes (`strict: true`) |
| Resolve conversations before merge | Required |
| Apply protection to administrators | Yes |
| Force pushes | Disabled |
| Branch deletions | Disabled |
| Required approving reviews | `0` |
| Required linear history | No |
| Required signed commits | No |
| Web commit signoff | No |
| Merge methods | Merge commit, squash, and rebase are all enabled |
| Delete head branch after merge | No |

The lack of required approving reviews, required linear history, required signatures, and automatic branch deletion are explicit governance limitations. Both `POST` and `PUT` attempts to enable the branch-protection linear-history subresource returned `404`, so the control remains unavailable through the repository API; the merge will use squash semantics operationally. A pull request and green CI are still enforced. Runtime trading code has no merge authority.

## Actions and dependency controls

| Control | Current state |
|---|---|
| GitHub Actions | Enabled |
| Allowed Actions policy | All actions allowed |
| Workflow default token permission | Read |
| Workflows may approve PR reviews | No |
| SHA pinning required by repository setting | No |
| Workflow implementation | Both third-party actions are pinned to full commit SHAs |
| Checkout credential persistence | Disabled in workflow |
| Actions secrets | `0` |
| Actions variables | `0` |
| Dependency vulnerability alerts | Enabled |
| Automated security fixes | Enabled and not paused |
| Dependabot updates | Monthly for Python packages and GitHub Actions |

The workflow is intentionally offline and credential-free: it grants only `contents: read`, sets `AAB4_CI_OFFLINE=true`, and does not receive trading/provider credentials.

## Secret scanning limitation

A read-only secret-scanning alerts request returns `404` with GitHub's explicit message that secret scanning is disabled. The earlier enablement attempt returned `422` because secret scanning/push protection was not available for this repository. Therefore:

- GitHub secret scanning: **disabled/unavailable**;
- GitHub push protection: **disabled/unavailable**;
- deterministic repository preflight: **enabled in CI**;
- external scanner: **not established as available in this audit**.

This limitation must remain visible. The project scanner passing is useful evidence, but it is not equivalent to GitHub Advanced Security secret scanning.

## Pull request and CI evidence

Draft PR `#1`, titled `Implement fixed-fractional equity risk and portfolio heat controls`, is open from `feat/percent-equity-risk-v8` to `main`. At observation:

- PR state: `OPEN`, `DRAFT`, mergeability reported as `MERGEABLE`;
- published reviewed head: `fe0cf92793859094bb81780525d55f6f83e8ea95`;
- workflow run: `29866599672`;
- job/check: `offline-verification` / `88756293472`;
- check conclusion: `SUCCESS`;
- tests executed: `559`;
- test result: `559` passed, `0` failed;
- deterministic replay: passed with `0` network calls;
- independent review: `0` unresolved critical/high findings.

The repository preflight, dependency checks, compilation, lint, scoped type checks, complete offline test suite, production-authority guard, and deterministic replay all passed in the protected clean checkout.

The earlier run `29864167645` failed because clean checkout lacked ignored/generated artifacts. Correction commit `fe0cf92793859094bb81780525d55f6f83e8ea95` removed those assumptions, and successful run `29866599672` is the replacement evidence. The failed run remains recorded rather than hidden.

## Runtime Git authority boundary

Runtime GitHub authority is `NONE`.

The committed architecture and operations contracts prohibit trading, research, scheduler, dashboard, and autonomy processes from pulling, modifying source, pushing, merging, enabling auto-merge, or writing GitHub state. A committed-source search found no bot-module command path that invokes `git push`, `git commit`, `gh pr`, or `gh api`. Development repository administration remains separate from bot runtime.

## Merge gate

The next governance-safe sequence is:

1. commit these sanitized governance audits;
2. push the feature branch;
3. require a fresh successful `offline-verification` run for the final PR head;
4. mark the PR ready only after that evidence review;
5. merge with squash semantics after the protected check is green.

Nothing in the private-repository setup grants paper or live trading authority. `LIVE-MONEY EXECUTION: FORBIDDEN` remains independent of GitHub governance.
