"""Optional AI coach for the nightly study.

It reads a compact numeric summary (no credentials, account ids, or raw market
payloads) and returns short notes plus at most four proposals, each naming an
index into a strategy's fixed parameter grid. The nightly study backtests
every proposal and adopts it only if it also wins on both windows, so the
model can suggest but never decide, and it can never touch risk limits,
symbols, orders, or code.
"""

from __future__ import annotations

import json
import logging
from typing import Any, cast

from trader.strategies import ALL

log = logging.getLogger(__name__)

REASONING_EFFORTS = ("none", "low", "medium", "high", "xhigh", "max")
MAX_OUTPUT_TOKENS = 64_000  # room for high-effort reasoning plus the short JSON answer
TIMEOUT_SECONDS = 1200.0  # high effort can think for several minutes; runs after the close


class CoachError(RuntimeError):
    pass

_INSTRUCTIONS = (
    "You are the trading coach for a paper-trading bot. Review the nightly research summary. "
    "P&L figures are basis points of account equity per trade at the bot's real position sizes. "
    "Write 3-6 short plain-English sentences on what is working, what is not, and why that may be "
    "(regime, volatility, trend vs. chop). Then propose at most 4 parameter variants to try, each as "
    "a strategy name and an index into that strategy's grid, only when the numbers support it. "
    "Only propose settings that differ from a strategy's chosen_params; if you agree with the current "
    "choices, say so in the notes and return no proposals. "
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
                "required": ["strategy", "grid_index", "why"],
                "properties": {
                    "strategy": {"type": "string"},
                    "grid_index": {"type": "integer"},
                    "why": {"type": "string"},
                },
            },
        },
    },
}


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

    def review(self, session, results: dict, ledger) -> dict | None:
        summary = {
            "session": session.day.isoformat(),
            "strategies": {
                name: {
                    "description": ALL[name].description,
                    "grid": ALL[name].grid,
                    "chosen_params": res.get("params"),
                    "train": _brief(res.get("train")),
                    "test": _brief(res.get("test")),
                    "paper_trades": res.get("live_trades"),
                    "paper_exp_bps": res.get("live_exp_bps"),
                    "weight": res.get("weight"),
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
            if isinstance(p, dict) and isinstance(p.get("strategy"), str) and isinstance(p.get("grid_index"), int):
                proposals.append({"strategy": p["strategy"], "grid_index": p["grid_index"],
                                  "why": str(p.get("why", ""))[:300]})
        usage = getattr(response, "usage", None)
        return {"notes": notes, "proposals": proposals, "model": self.model, "effort": self.effort,
                "input_tokens": getattr(usage, "input_tokens", None),
                "output_tokens": getattr(usage, "output_tokens", None)}


def _brief(m: dict | None) -> dict | None:
    if not m:
        return None
    return {k: (round(v, 3) if isinstance(v, float) else v) for k, v in m.items()
            if k in ("trades", "win_rate", "exp_bps", "total_bps", "profit_factor", "max_drawdown_bps", "t_stat")}
