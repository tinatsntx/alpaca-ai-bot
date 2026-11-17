"""Settings for the paper-trading engine.

Risk limits are code defaults (the owner-approved "moderate" profile) rather
than runtime switches, so they only change through a reviewed commit.
"""

from __future__ import annotations

import logging
import os
import re
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Callable, Mapping
from urllib.parse import urlsplit

log = logging.getLogger(__name__)

_SLACK_WEBHOOK = re.compile(r"https://hooks\.slack\.com/services/[A-Za-z0-9/_-]+")

# 30 liquid, normally easy-to-borrow names: 6 ETFs + 24 large caps.
DEFAULT_UNIVERSE: tuple[str, ...] = (
    "SPY", "QQQ", "IWM", "DIA", "XLF", "XLE",
    "AAPL", "MSFT", "NVDA", "AMZN", "META", "GOOGL", "TSLA", "AMD", "AVGO", "NFLX",
    "JPM", "BAC", "XOM", "UNH", "LLY", "COST", "WMT", "HD", "CRM", "ORCL",
    "MU", "PLTR", "UBER", "BA",
)

MAX_UNIVERSE = 30


class ConfigError(ValueError):
    pass


@dataclass(frozen=True)
class RiskConfig:
    # Owner-approved moderate profile (2026-09-22).
    risk_per_trade_pct: float = 0.005  # equity risked between entry and stop
    max_position_pct: float = 0.15  # notional cap per position
    max_positions: int = 5  # concurrent bot positions (intraday + swing)
    swing_reserved_slots: int = 1  # day trades leave this many slots free for the 15:45 swing check
    max_gross_exposure_pct: float = 0.90  # backstop on total |notional|
    daily_loss_stop_pct: float = 0.02  # halt new entries at -2% vs prior close equity
    max_entries_per_day: int = 20  # intraday entries
    max_swing_entries_per_day: int = 5
    pdt_min_equity: float = 25_500.0  # below this, no day-trade strategies
    min_price: float = 5.0
    allow_short: bool = True
    min_stop_bps: float = 15.0
    max_stop_bps: float = 1500.0
    entry_collar_bps: float = 10.0  # marketable-limit collar around the last price
    entry_timeout_seconds: int = 60
    max_signal_age_seconds: int = 150
    flatten_minutes_before_close: int = 5
    no_new_intraday_minutes_before_close: int = 20
    swing_minutes_before_close: int = 15


@dataclass(frozen=True)
class Settings:
    state_dir: Path
    api_key: str = field(default="", repr=False)
    secret_key: str = field(default="", repr=False)
    universe: tuple[str, ...] = DEFAULT_UNIVERSE
    risk: RiskConfig = field(default_factory=RiskConfig)
    live_feed: str = "iex"  # free plan: real-time IEX only
    research_feed: str = "iex"  # same feed as live signals, for parity
    daily_feed: str = "sip"  # prior-session daily bars are old enough for SIP
    intraday_research_days: int = 120  # ~6 months: choose on the older 80, check on the latest 40
    intraday_test_days: int = 40
    swing_research_days: int = 250
    swing_test_days: int = 60
    dashboard_port: int = 8765
    enabled_strategies: tuple[str, ...] | None = None
    # Owner's decision (2026-10-19): no day trades. Intraday strategies are still
    # studied nightly; TRADER_DAY_TRADING=on turns them back on.
    day_trading: bool = False
    openai_api_key: str | None = field(default=None, repr=False)
    coach_model: str = "gpt-6.1-sol"  # owner's choice (2026-10-06): GPT-6.1 Sol at high reasoning
    coach_effort: str = "high"
    slack_webhook_url: str | None = field(default=None, repr=False)  # phone alerts (trader/alerts.py)
    heartbeat_url: str | None = field(default=None, repr=False)  # outside dead-worker monitor

    @property
    def has_credentials(self) -> bool:
        return bool(self.api_key and self.secret_key)

    def with_overrides(self, **changes) -> "Settings":
        return replace(self, **changes)


def read_env_file(path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    try:
        text = path.read_text(encoding="utf-8")
    except (FileNotFoundError, IsADirectoryError, PermissionError):
        return values
    for raw in text.splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        if line.startswith("export "):
            line = line[len("export "):]
        key, value = line.split("=", 1)
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
            value = value[1:-1]
        values[key.strip()] = value
    return values


def _bool(value: str | None, default: bool) -> bool:
    if value is None or value == "":
        return default
    return value.strip().lower() in {"1", "true", "yes", "on"}


def _is_slack_webhook(value: str) -> bool:
    return _SLACK_WEBHOOK.fullmatch(value) is not None


def _is_heartbeat_url(value: str) -> bool:
    if len(value) > 300 or "@" in value or not value.isprintable() or any(ch.isspace() for ch in value):
        return False
    try:
        parts = urlsplit(value)
        return parts.scheme == "https" and bool(parts.hostname)
    except ValueError:
        return False


def _optional_url(env: Mapping[str, str], name: str, valid: Callable[[str], bool]) -> str | None:
    """An optional URL setting; a malformed one is ignored (fail small) and never logged."""
    value = (env.get(name) or "").strip()
    if not value:
        return None
    if not valid(value):
        log.warning("%s is malformed; ignoring it", name)
        return None
    return value


def default_state_dir() -> Path:
    render_disk = Path("/var/lib/aab4/private")
    if render_disk.is_dir():
        return render_disk / "trader"
    return Path(__file__).resolve().parent.parent / "runtime" / "trader"


def default_env_file() -> Path:
    return Path(__file__).resolve().parent.parent / ".env"


def load_settings(
    *,
    state_dir: Path | None = None,
    env_file: Path | None = None,
    environ: Mapping[str, str] | None = None,
    require_credentials: bool = True,
) -> Settings:
    env: dict[str, str] = {}
    env.update(read_env_file(env_file or default_env_file()))
    env.update({k: v for k, v in (environ if environ is not None else os.environ).items()})

    api_key = env.get("ALPACA_API_KEY", "").strip()
    secret_key = env.get("ALPACA_SECRET_KEY", "").strip()
    if require_credentials and not (api_key and secret_key):
        raise ConfigError("ALPACA_API_KEY and ALPACA_SECRET_KEY are required")
    # Defense in depth: Alpaca live keys start with "AK"; paper keys with "PK".
    if api_key.upper().startswith("AK"):
        raise ConfigError("refusing a live-trading API key; this engine is paper-only")

    universe = DEFAULT_UNIVERSE
    if env.get("TRADER_UNIVERSE"):
        symbols = tuple(dict.fromkeys(s.strip().upper() for s in env["TRADER_UNIVERSE"].split(",") if s.strip()))
        if not symbols:
            raise ConfigError("TRADER_UNIVERSE is empty")
        universe = symbols
    if len(universe) > MAX_UNIVERSE:
        raise ConfigError(f"universe is limited to {MAX_UNIVERSE} symbols")

    risk = RiskConfig(allow_short=_bool(env.get("TRADER_ALLOW_SHORT"), True))

    enabled = None
    if env.get("TRADER_ENABLED_STRATEGIES"):
        enabled = tuple(s.strip() for s in env["TRADER_ENABLED_STRATEGIES"].split(",") if s.strip())

    resolved_state = state_dir or (Path(env["TRADER_STATE_DIR"]) if env.get("TRADER_STATE_DIR") else default_state_dir())

    effort = (env.get("TRADER_COACH_EFFORT") or "high").strip().lower()
    if effort not in ("none", "low", "medium", "high", "xhigh", "max"):
        raise ConfigError(f"TRADER_COACH_EFFORT {effort!r} is not a reasoning effort")

    port = env.get("TRADER_DASHBOARD_PORT")
    return Settings(
        state_dir=resolved_state,
        api_key=api_key,
        secret_key=secret_key,
        universe=universe,
        risk=risk,
        dashboard_port=int(port) if port not in (None, "") else 8765,
        enabled_strategies=enabled,
        day_trading=_bool(env.get("TRADER_DAY_TRADING"), False),
        openai_api_key=(env.get("OPENAI_API_KEY") or "").strip() or None,
        coach_model=(env.get("TRADER_COACH_MODEL") or "gpt-6.1-sol").strip(),
        coach_effort=effort,
        slack_webhook_url=_optional_url(env, "TRADER_SLACK_WEBHOOK_URL", _is_slack_webhook),
        heartbeat_url=_optional_url(env, "TRADER_HEARTBEAT_URL", _is_heartbeat_url),
    )
