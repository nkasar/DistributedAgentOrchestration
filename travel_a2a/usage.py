"""Tokens and cost of model calls.

Prices are USD per million tokens (input, output, cache read, cache write 5 min, cache write
1 h) from https://platform.claude.com/docs/en/about-claude/pricing, checked 2026-12-22.
Update them when they change. A model that is not listed is counted at the highest price, so a
limit stops a trip too early rather than too late.
"""
from __future__ import annotations

from typing import Any

PRICES = {
    "claude-opus-5-6": (4, 20, 0.20, 5, 8),
    "claude-opus-5-5": (4, 20, 0.20, 5, 8),
    "claude-sonnet-5-6": (2, 10, 0.10, 2.5, 4),
    "claude-sonnet-5-5": (2, 10, 0.10, 2.5, 4),
    "claude-haiku-5-5": (0.5, 2.5, 0.05, 0.625, 1),     # the rate for prompts over 100k tokens
}
HIGHEST = (10, 50, 1, 12.5, 20)

Usage = dict[str, Any]      # {"tokens": int, "cost_usd": float}


def nothing() -> Usage:
    return {"tokens": 0, "cost_usd": 0.0}


def add(a: Usage, b: Usage | None) -> Usage:
    b = b or nothing()
    return {"tokens": a["tokens"] + b["tokens"], "cost_usd": round(a["cost_usd"] + b["cost_usd"], 6)}


def _count(model: str | None, fresh: int, out: int, read: int, write: int, write_1h: int) -> Usage:
    p = PRICES.get(model or "") or next(
        (v for k, v in PRICES.items() if (model or "").startswith(k + "-")), HIGHEST)
    cost = (fresh * p[0] + out * p[1] + read * p[2] + write * p[3] + write_1h * p[4]) / 1e6
    return {"tokens": fresh + out + read + write + write_1h, "cost_usd": round(cost, 6)}


def of_response(response: Any) -> Usage:
    """Usage of a Messages API response. With a server-side fallback every attempt counts, at
    the price of the model that ran it (some refusals are free, so this can be a bit high)."""
    usage = getattr(response, "usage", None)
    if usage is None:
        return nothing()
    total = nothing()
    for part in getattr(usage, "iterations", None) or [usage]:
        def n(name: str, obj: Any = part) -> int:
            return getattr(obj, name, None) or 0
        written = n("cache_creation_input_tokens")
        long = n("ephemeral_1h_input_tokens", getattr(part, "cache_creation", None))
        model = getattr(part, "model", None) or getattr(response, "model", None)
        total = add(total, _count(model, n("input_tokens"), n("output_tokens"),
                                  n("cache_read_input_tokens"), written - long, long))
    return total


def of_langchain(by_model: dict[str, Any]) -> Usage:
    """Usage collected by LangChain's ``get_usage_metadata_callback``."""
    total = nothing()
    for model, u in by_model.items():
        details = u.get("input_token_details") or {}
        read, write = details.get("cache_read") or 0, details.get("cache_creation") or 0
        total = add(total, _count(model, u["input_tokens"] - read - write, u["output_tokens"],
                                  read, write, 0))
    return total
