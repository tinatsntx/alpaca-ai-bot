# Human-reviewed source-binding amendment report

Status: COMPLETE

## Authorization and scope

The operator authorized the source-binding mini-phase on 2026-07-27. The recorded authorization
context is `2026-07-27T17:40:32.2856756Z`.

The mini-phase added three successor chains:

- Strategy V1 / runtime V9 r4 for final `alpaca_bot/cli.py` plus the minimum pinned loader;
- basic IEX capture r2 for final toolchain and read-only dashboard bytes; and
- Autonomy Ladder V1 r1 for the final repository operating-contract document.

All predecessor artifacts remain byte-identical. The amendment changes no strategy, ladder
policy, risk threshold, cost, limit, market-data behavior, session-engine behavior, paper-only
routing, or broker authority.

## Successor identities

| Chain | Artifact identity |
| --- | --- |
| Strategy V1 / runtime V9 r4 | byte SHA-256 `c2a32eb4b02668aecfcab214033cd853981a68f527b62d2787f75e4a315b3a5c`; content SHA-256 `30289749147ca833eb0da79473976dfe5576d670901fd453dca503df46855ca7` |
| Basic IEX capture r2 | byte SHA-256 `1efb8db7c60dd7a921a05748995bf8567a694d4c23b3cf022ea5ad907f43d66d`; content SHA-256 `7a280352da60a913a6bf2100b3625b2293d4e6eeb0ec16cdcc66ed2c162d34d2` |
| Autonomy Ladder document r1 | byte SHA-256 `1d15314983587340d99fc5b4b9323fa91779a720a0ac7967907a4c7a59b8c737`; content SHA-256 `dd00f62cdd2dc69bc4a29d5f902f5b349382b196be83a61c66f3ad02f408ae1d` |

## Verification

```text
combined integrity suite:
Ran 126 tests in 8.899s
OK

full discovery:
Ran 1158 tests in 449.902s
OK (skipped=7)

independent offline runner:
Ran 1160 tests in 450.494s
OK (skipped=7)

coverage baseline generation:
Ran 1160 tests in 1042.673s
OK (skipped=7)
COV000 baseline updated: artifacts\coverage_baseline.json

coverage comparison:
Ran 1160 tests in 1295.929s
OK (skipped=7)
COV000 coverage gate passed: overall 80.37%

STATIC_GUARD_PASSED
determinism_verified: true
network_calls: 0
No broken requirements found.
repository preflight: PASSED
FULL_RUNTIME_DEPENDENCY_LOCK_CONSISTENT
All checks passed!
0 errors, 0 warnings, 0 informations
```

The authorized pinned-source diff is exactly `alpaca_bot/autonomy_runtime.py`. Frozen
`strategy.py`, `autonomy_ladder.py`, `market_data_adapter.py`,
`production_session_engine.py`, and `production_session_market_data.py` are unchanged.

The percentage-risk audit is retained as an immutable historical snapshot. It does not attest
the current `adaptive_governance.py` bytes, and no such attestation is claimed here.

No gate, cost, test, or limit was weakened. No edge claim is made. Live-money execution remains structurally forbidden.
