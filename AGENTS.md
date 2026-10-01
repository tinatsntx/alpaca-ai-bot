# Agent operating contract

This repository runs an Alpaca **paper-trading** bot. The active code is the
lean engine in `trader/` (see `docs/TRADER_V5.md`). The previous sealed,
ORB-only bot in `alpaca_bot/` is retired as of 2026-09-22: it is kept for
reference only and must not be extended or redeployed.

The owner replaced the old contract (sealed source amendments, one frozen
strategy, fail-closed-for-the-whole-day gates) because it never produced a
trade. Keep the real safety rails below; do not rebuild the bureaucracy.

## Hard rules (change only with the owner's explicit approval)

1. **Paper only.** The only trading endpoint is the fixed
   `https://paper-api.alpaca.markets` in `trader/alpaca_rest.py`. No live mode,
   live URL, endpoint override, or paper/live switch. Live keys (prefix `AK`)
   are refused at startup.
2. **Only the bot's own positions.** Every order carries a deterministic `t5-`
   client order id and is recorded in the ledger before it is sent. Exits touch
   only ledger-owned quantities. Never cancel or liquidate account-wide, and
   never adopt positions the bot did not open.
3. **Risk limits** live in `trader/config.py` (owner-approved moderate profile,
   2026-09-22): 0.5% of equity risked per trade, 15% max per position, 5
   positions at once, 90% gross cap, new entries halt at -2% on the day, day
   trades pause below $25,500 equity (PDT guard). Change them only when the
   owner asks.
4. **Secrets.** Never log, print, or commit credentials, account ids, or raw
   provider payloads. `tools/repository_preflight.py` runs in the commit hook
   and CI. Render secret files must never be copied into the image
   (`.dockerignore`).
5. **AI is advisory.** The nightly coach may only propose setting values
   within each strategy's declared `bounds` (owner-approved 2026-09-28),
   including complete recipes for the `swing_recipe` slot assembled from its
   fixed building blocks (owner-approved 2026-10-01). A setting is adopted
   only if the backtest confirms it on both windows; a recipe only if it
   passes the strategy lab (`trader/lab.py`: ten years of daily bars, beats
   the same money held in SPY, profitable on the ETFs alone, and passes a
   held-back final two years the AI never sees). Either then trades at half
   size as a paper trial until the bot's own paper trades confirm it. AI,
   news, or social text can never place orders or change risk limits, bounds,
   building blocks, lab thresholds, symbols, or code.
6. **No runtime authority over source or deploys.** The running bot never
   pulls, pushes, merges, deploys, or modifies its own source.

## Engineering rules

- **Fail small.** An error may skip a symbol, a signal, or one step of the
  loop; it must not end the trading day. Only the daily-loss stop or the
  operator `PAUSE` file (in the state directory) stops new entries.
- **One code path.** Strategies are pure, causal functions of bar history,
  shared by the live engine and the backtester. Tests enforce causality; keep
  it that way.
- **Honest evidence.** Backtests and paper results are evidence, not promises.
  Measure strategies in money per trade at the bot's real position sizes
  (equity basis points), after costs. Never describe results as guaranteed.
- UTC for storage; America/New_York only for market-session logic.

## Checks (run before every commit; the hook runs them)

```powershell
python tools/repository_preflight.py --root .
python -m ruff check trader ops/render_worker/trader_launcher.py
python -m pyright trader
python -m unittest discover -s trader/tests -t . -v
python -m trader selftest
```

## Deploying

The Render background worker `alpaca-paper-worker`
(`srv-da7fcr2d0e5s73edq0p0`) builds `Dockerfile.render` from `main` with
auto-deploy off and runs `ops/render_worker/trader_launcher.py`. Deploy only
while the market is closed, after the checks pass. See `docs/TRADER_V5.md`.
