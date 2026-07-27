# Codex 10x Program Baseline

Recorded: 2026-07-27 (America/Chicago)

Status: GREEN

This baseline was recorded in the isolated clone at
`C:\Users\mstin\code\alpaca_ai_bot_codex` before implementation changes. The live checkout and
its scheduled tasks were not accessed by any baseline command.

## Environment

```text
Git baseline: 498f575 Recover autonomous paper lifecycle and monitor health
Python: 3.12.10
coverage: 7.15.2
ruff: 0.15.22
pyright: 1.1.411
Network use: none
Broker clients created by offline runner: 0
Orders submitted by offline runner: 0
Authority reported by offline runner: SHADOW_ONLY
Live money reported by offline runner: STRUCTURALLY_FORBIDDEN
```

## Required checks

### `python -m unittest discover -s tests -v`

```text
----------------------------------------------------------------------
Ran 1087 tests in 236.164s

OK (skipped=7)
```

### `python -m unittest test_connection.py test_x_sentiment.py -v`

```text
test_legacy_account_helper_is_disabled (test_connection.LegacyConnectivitySafetyTest.test_legacy_account_helper_is_disabled) ... ok
test_returns_shadow_unavailable_without_network (test_x_sentiment.LegacySentimentSafetyTest.test_returns_shadow_unavailable_without_network) ... ok

----------------------------------------------------------------------
Ran 2 tests in 0.000s

OK
```

### `python -m alpaca_bot.static_guard`

```text
STATIC_GUARD_PASSED
```

### `python -m alpaca_bot.cli replay --fixture tests\fixtures\replay_session.json --verify-determinism`

```text
"determinism_verified": true
"network_calls": 0
"order_sequence_sha256": "1784107581b2ee3740d00e8d3e36cdc409a7b43e95f626f3d777f0051240e3f2"
"result_sha256": "171373f9cd517b5fd23046e55e82efb230d01add594d3737a4be52975474da03"
"status": "PASSED"
```

### `python -m compileall -q alpaca_bot tests`

```text
Exit code: 0
```

### `python -m pip check`

```text
No broken requirements found.
```

## Additional universal checks

### `python tools\repository_preflight.py --root . --json`

```text
"candidate_files_scanned": 264
"findings": []
"offline": true
"schema_version": 1
"scope": "WORKTREE_AND_TRACKED_SET"
"secret_values_included": false
"status": "PASSED"
```

### `python tools\check_lock_consistency.py --root .`

```text
FULL_RUNTIME_DEPENDENCY_LOCK_CONSISTENT
```

### `python -m ruff check alpaca_bot tests tools`

```text
All checks passed!
```

### `python -m pyright`

```text
0 errors, 0 warnings, 0 informations
```

### `$env:AAB4_CI_OFFLINE = "true"; python tools\offline_test_runner.py`

```text
{"authority":"SHADOW_ONLY","broker_clients_created":0,"credentials_in_output":false,"individual_stock_paper_authority":"DISABLED","live_money":"STRUCTURALLY_FORBIDDEN","orders_submitted":0,"status":"NO_WATCHLIST"}
----------------------------------------------------------------------
Ran 1089 tests in 239.251s

OK (skipped=7)
```

## Baseline attestation

The clone began clean at `498f575`; the setup documents in `docs/codex/` were the only
uncommitted files. No gate, cost, test, or limit was weakened. No edge claim is made. Pinned and
frozen files were untouched.
