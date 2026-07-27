# Human-reviewed source-binding amendment mini-phase

## Authorization

The operator explicitly authorized this mini-phase in the implementation thread on
2026-07-27. The orchestrator recorded the authorization context at
`2026-07-27T17:40:32.2856756Z`.

This authorization is narrow. It permits:

- new additive, content-addressed successor amendments;
- the minimum `alpaca_bot/autonomy_runtime.py` loader change required to verify the Strategy
  V1 / production runtime V9 successor chain; and
- integrity tests and documentation for those successors.

It does not permit changing Strategy V1, the Autonomy Ladder V1 policy or evaluator, market-data
behavior, production-session behavior, risk or cost thresholds, order authority, paper-only
routing, or an existing baseline/manifest/amendment.

## Required successor chains

1. Strategy V1 / production runtime V9: bind the final `alpaca_bot/cli.py` bytes and the minimal
   pinned loader change as a successor to the retained r3 amendment.
2. Dynamic watchlist / basic IEX capture: bind the final toolchain configuration and read-only
   dashboard bytes as a successor to the retained r1 source amendment.
3. Autonomy Ladder V1: bind the factual `AGENTS.md` additions without modifying the frozen policy
   manifest.

Every successor must retain `NO_TRADE`, `NO_EDGE_CLAIM`, no live-money authority, no strategy or
risk parameter change, and zero broker mutation authority.

## Completion gates

The mini-phase is complete only when:

- exact predecessor, content-address, replacement-set, tamper, missing, and ambiguity checks pass;
- full unit discovery and the offline runner pass;
- static guard, deterministic replay, compileall, pip check, repository preflight, lock
  consistency, Ruff, and Pyright pass;
- the coverage baseline is generated from the final green offline tree and its gate passes;
- the only formerly forbidden source diff is the explicitly authorized minimal
  `alpaca_bot/autonomy_runtime.py` loader change; and
- the clean result is pushed directly to `origin/main` with no PR and the remote SHA is verified.

Synthetic and offline evidence proves mechanics only. This mini-phase makes no strategy-edge,
provider-validation, paper-readiness, or live-session claim.
