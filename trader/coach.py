"""Optional AI coach for the nightly study.

It reads a compact numeric summary (no credentials, account ids, or raw market
payloads): every setting the study tested, each strategy's declared bounds,
the settings it found on earlier nights and how their paper trials went, and
what was already rejected. It returns short notes plus at most four proposals,
each a complete set of setting values within the strategy's bounds. The
nightly study backtests every proposal and adopts one only if it wins on both
windows, and then only at reduced size until the bot's own paper trades
confirm it. The model can suggest but never decide, and it can never touch
risk limits, symbols, orders, or code.
"""

from __future__ import annotations

import json
import logging
from typing import Any, cast

from trader.strategies import ALL, Choice

log = logging.getLogger(__name__)

REASONING_EFFORTS = ("none", "low", "medium", "high", "xhigh", "max")
MAX_OUTPUT_TOKENS = 64_000  # room for high-effort reasoning plus the short JSON answer
TIMEOUT_SECONDS = 1200.0  # high effort can think for several minutes; runs after the close


class CoachError(RuntimeError):
    pass

_INSTRUCTIONS = (
    "You are the research coach for a paper-trading bot. Each night it backtests a small set of settings "
    "per strategy on older sessions, checks the chosen one on the most recent sessions, and sizes each "
    "strategy by how it did (weight 0 = benched). P&L figures are basis points of account equity per trade "
    "at the bot's real position sizes, after costs. "
    "Write 3-6 short plain-English sentences on what is working, what is not, and why that may be "
    "(regime, volatility, trend vs. chop). Then propose at most 4 NEW settings worth testing: for a strategy, "
    "give a value for every one of its settings, each within that strategy's bounds. Look for settings "
    "between or beyond the ones already tested, where the older-session results suggest improvement; "
    "benched strategies are the biggest opportunity. Do not repeat the current setting, a setting already "
    "tested tonight, or one listed as rejected. "
    "The bot backtests each proposal: it is adopted only if it matches or beats the current setting on the "
    "older sessions and makes money on the recent sessions, better than the current setting; it then "
    "trades at half size as a paper trial until 15 paper trades confirm it. "
    "If the numbers give no reason to try anything, say so and return no proposals. "
    "One strategy, swing_recipe, is a recipe slot: a daily swing strategy assembled from building blocks "
    "(its recipe_guide explains each setting). Propose a complete recipe for it when you have a reasoned idea "
    "for a lasting edge. Recipes are judged by a stricter strategy lab over about ten years of daily bars: at "
    "least 40 trades, a t-statistic of at least 2, beating the same share of money simply held in SPY over "
    "the search period and making money on the six ETFs alone (the stocks were picked with hindsight), and then "
    "also profitable and ahead of SPY in a held-back final two years whose results "
    "you never see (you only learn pass or fail). Most recipes fail; do not repeat a rejected one. "
    "You cannot change risk limits, symbols, or position sizes. Be concise and do not invent data."
)

_SCHEMA = {
    "type": "object",
    "additionalProperties": False,
    "required": ["notes", "proposals"],
    "properties": {
        "notes": {"type": "string"},
        "proposals": {
            "type": "array",
            "items": {
                "type": "object",
                "additionalProperties": False,
                "required": ["strategy", "settings", "why"],
                "properties": {
                    "strategy": {"type": "string"},
                    "settings": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "additionalProperties": False,
                            "required": ["name", "value"],
                            "properties": {"name": {"type": "string"}, "value": {"type": "string"}},
                        },
                    },
                    "why": {"type": "string"},
                },
            },
        },
    },
}


def describe_bounds(strategy) -> dict:
    out = {}
    for key, bound in strategy.bounds.items():
        if isinstance(bound, Choice):
            out[key] = {"choices": list(bound.values)}
        else:
            out[key] = {"min": bound.lo, "max": bound.hi, "whole_number": bound.integer}
    return out


class Coach:
    def __init__(self, api_key: str, model: str, effort: str = "high", client=None):
        if effort not in REASONING_EFFORTS:
            raise ValueError(f"unsupported reasoning effort {effort!r}")
        self.model = model
        self.effort = effort
        if client is None:
            from openai import OpenAI
            # No automatic retries: one long reasoning request per night is enough.
            client = OpenAI(api_key=api_key, timeout=TIMEOUT_SECONDS, max_retries=0)
        self.client = client

    @staticmethod
    def from_settings(settings) -> "Coach | None":
        if not settings.openai_api_key:
            return None
        try:
            return Coach(settings.openai_api_key, settings.coach_model, settings.coach_effort)
        except Exception as exc:  # missing package or bad config: the study runs without a coach
            log.warning("coach unavailable: %s", type(exc).__name__)
            return None

    def review(self, session, results: dict, ledger, memory: dict | None = None) -> dict | None:
        memory = memory or {}
        found = memory.get("ai_variants") or {}
        rejected = memory.get("rejected") or {}
        summary = {
            "session": session.day.isoformat(),
            **({"owner_notice": str(memory["notice"])[:400]} if memory.get("notice") else {}),
            "strategies": {
                name: {
                    "description": ALL[name].description,
                    "bounds": describe_bounds(ALL[name]),
                    "current_settings": res.get("params"),
                    "current_older_sessions": _brief(res.get("train")),
                    "current_recent_sessions": _brief(res.get("test")),
                    "settings_tested_tonight_on_older_sessions": [
                        {"settings": row.get("params"), "trades": row.get("train_trades"),
                         "exp_bps": _round(row.get("train_exp_bps")),
                         # below the minimum trade count the study scores a setting -1e9; show that as unrated
                         "t_stat": _round(row["score"]) if (row.get("score") or 0.0) > -1e8 else None}
                        for row in (res.get("grid") or [])[:30]
                    ],
                    "paper_trades": res.get("live_trades"),
                    "paper_exp_bps": _round(res.get("live_exp_bps")),
                    "weight": res.get("weight"),
                    "status": res.get("status"),
                    "settings_found_on_earlier_nights": [
                        {k: v.get(k) for k in ("params", "status", "added", "paper_trades", "paper_exp_bps", "lab")
                         if k != "lab" or v.get("lab")}
                        for v in (found.get(name) or [])[:10]
                    ],
                    **({"recipe_guide": getattr(ALL[name], "guide")} if hasattr(ALL[name], "guide") else {}),
                    "rejected_recently": [
                        {k: v.get(k) for k in ("params", "night", "reason")} for v in (rejected.get(name) or [])[:12]
                    ],
                }
                for name, res in results.items()
            },
            "recent_paper_trades": [
                {"symbol": p.symbol, "strategy": p.strategy, "side": p.side,
                 "r": round(p.r_multiple or 0.0, 2), "exit": p.exit_reason}
                for p in ledger.closed_trades(limit=40)
            ],
        }
        response = self.client.responses.create(
            model=self.model,
            instructions=_INSTRUCTIONS,
            input=json.dumps(summary, sort_keys=True, default=str),
            reasoning=cast(Any, {"effort": self.effort}),  # validated against REASONING_EFFORTS above
            max_output_tokens=MAX_OUTPUT_TOKENS,
            text={"format": {"type": "json_schema", "name": "coach_review", "strict": True, "schema": _SCHEMA}},
            tools=[],
            store=False,
        )
        status = getattr(response, "status", None)
        if status != "completed":
            raise CoachError(f"coach response {status}")
        text = getattr(response, "output_text", None)
        if not isinstance(text, str) or not text.strip():
            raise CoachError("coach response had no text")
        doc = json.loads(text)
        notes = str(doc.get("notes", ""))[:2000]
        proposals = []
        for p in (doc.get("proposals") or [])[:4]:
            if not isinstance(p, dict) or not isinstance(p.get("strategy"), str):
                continue
            settings = {}
            for item in p.get("settings") or []:
                if isinstance(item, dict) and isinstance(item.get("name"), str):
                    settings[item["name"][:40]] = str(item.get("value", ""))[:40]
            proposals.append({"strategy": p["strategy"][:40], "settings": settings,
                              "why": str(p.get("why", ""))[:300]})
        usage = getattr(response, "usage", None)
        return {"notes": notes, "proposals": proposals, "model": self.model, "effort": self.effort,
                "input_tokens": getattr(usage, "input_tokens", None),
                "output_tokens": getattr(usage, "output_tokens", None)}


def _round(value):
    return round(value, 3) if isinstance(value, float) else value


def _brief(m: dict | None) -> dict | None:
    if not m:
        return None
    return {k: (round(v, 3) if isinstance(v, float) else v) for k, v in m.items()
            if k in ("trades", "win_rate", "exp_bps", "total_bps", "profit_factor", "max_drawdown_bps", "t_stat")}
