# Alpaca Paper Trader (v5)

A lean, paper-only trading bot for Alpaca. It watches 30 liquid stocks and
ETFs, runs six strategies (four intraday, two swing, long and short), sizes
every trade from a fixed risk budget, protects each position with broker-side
stops, and studies its own results every night to decide which strategies to
trade the next day.

**Paper money only.** The only trading endpoint in the code is
`https://paper-api.alpaca.markets`; there is no live mode.

- How it works, daily timeline, strategies, risk limits, the nightly study,
  and operating instructions: [`docs/TRADER_V5.md`](docs/TRADER_V5.md)
- Rules for anyone (or any agent) changing the code: [`AGENTS.md`](AGENTS.md)

## Quick start (local)

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --requirement requirements-ci.lock
python -m trader selftest          # offline full-day rehearsal, no network
python -m trader doctor            # read-only check of your paper account and data
```

Credentials come from `.env` (`ALPACA_API_KEY`, `ALPACA_SECRET_KEY`; paper keys
only). Optional: `OPENAI_API_KEY` enables the nightly AI coach;
`TRADER_UNIVERSE`, `TRADER_ALLOW_SHORT`, `TRADER_ENABLED_STRATEGIES` adjust the
defaults.

## Production

Runs on the Render background worker `alpaca-paper-worker` via
`ops/render_worker/trader_launcher.py`. Check on it with:

```powershell
.\ops\render_dashboard\trader_status.ps1 -Report
.\ops\render_dashboard\open_trader_dashboard.ps1
```

## Legacy

The previous sealed, single-strategy bot (V4, `alpaca_bot/`, its tests,
tools, and docs) is retired but kept for reference. Its README is in
[`docs/legacy/README_V4.md`](docs/legacy/README_V4.md).
