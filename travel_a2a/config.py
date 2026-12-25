from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

def _env(name: str, default: str) -> str:
    return os.environ.get(name) or default


def _default_rag_dir() -> str:
    # computed on use, not at import: the Temporal workflow sandbox forbids Path.resolve()
    return _env("A2A_RAG_DIR", str(Path(__file__).resolve().parent.parent / "data" / "rag"))


@dataclass
class Settings:
    mode: str = "mock"                     # "mock" (offline) | "claude"
    model: str = field(default_factory=lambda: _env("A2A_MODEL", "claude-opus-5-5"))
    effort: str = field(default_factory=lambda: _env("A2A_EFFORT", "medium"))
    fallbacks: bool = field(default_factory=lambda: os.environ.get("A2A_FALLBACKS", "1") != "0")
    # Postgres for the agents' tasks, conversations and bookings; empty = in memory.
    # It holds a password, so keep it out of logs (repr=False).
    database_url: str = field(default_factory=lambda: _env("A2A_DATABASE_URL", ""), repr=False)
    # ---- access (see travel_a2a/auth.py). Empty = no authentication, for one computer only.
    auth_tokens: str = field(default_factory=lambda: _env("A2A_AUTH_TOKENS", ""), repr=False)
    flight_token: str = field(default_factory=lambda: _env("A2A_FLIGHT_TOKEN", ""), repr=False)
    hotel_token: str = field(default_factory=lambda: _env("A2A_HOTEL_TOKEN", ""), repr=False)
    help_token: str = field(default_factory=lambda: _env("A2A_HELP_TOKEN", ""), repr=False)
    events_token: str = field(default_factory=lambda: _env("A2A_EVENTS_TOKEN", ""), repr=False)
    approvers: str = field(default_factory=lambda: _env("A2A_APPROVERS", ""), repr=False)

    # ---- limits per trip; 0 = no limit
    max_trip_tokens: int = field(default_factory=lambda: int(_env("A2A_MAX_TRIP_TOKENS", "1000000")))
    max_trip_cost_usd: float = field(
        default_factory=lambda: float(_env("A2A_MAX_TRIP_COST_USD", "5")))
    max_trip_seconds: int = field(
        default_factory=lambda: int(_env("A2A_MAX_TRIP_SECONDS", str(7 * 24 * 3600))))
    # a booking above this total price waits for a person (Temporal engine only)
    approval_over_usd: float = field(default_factory=lambda: float(_env("A2A_APPROVAL_OVER_USD", "0")))
    approval_timeout_seconds: int = field(
        default_factory=lambda: int(_env("A2A_APPROVAL_TIMEOUT_SECONDS", str(3 * 24 * 3600))))

    # ---- timeouts and outages (docs/OUTAGES.md)
    # seconds an agent may take for one message; 0 = 15, or 240 if Claude powers the agents
    call_timeout: int = field(default_factory=lambda: int(_env("A2A_CALL_TIMEOUT_SECONDS", "0")))
    # keep a booked flight and wait this long for the hotel agent; 0 = cancel at once
    hold_seconds: int = field(default_factory=lambda: int(_env("A2A_HOLD_SECONDS", "7200")))
    # another copy of Temporal or the database may take over: how long to wait for it before
    # telling the traveller about an outage. 0 = there is only one copy
    takeover_seconds: float = field(
        default_factory=lambda: float(_env("A2A_TAKEOVER_SECONDS", "0")))
    # keep trying to undo a trip for so long before a person has to look
    rollback_seconds: int = field(default_factory=lambda: int(_env("A2A_ROLLBACK_SECONDS", "86400")))
    model_timeout: int = field(default_factory=lambda: int(_env("A2A_MODEL_TIMEOUT_SECONDS", "120")))
    # failures in a row that open an agent's circuit breaker (0 = never), and for how long
    breaker_failures: int = field(default_factory=lambda: int(_env("A2A_BREAKER_FAILURES", "3")))
    breaker_seconds: float = field(default_factory=lambda: float(_env("A2A_BREAKER_SECONDS", "10")))
    # calls that one copy of an agent handles at the same time; more get "busy" (0 = no limit)
    max_calls: int = field(default_factory=lambda: int(_env("A2A_MAX_CALLS", "16")))

    # compare bookings with trips this often and cancel leftovers (needs a database); 0 = never
    reconcile_minutes: int = field(default_factory=lambda: int(_env("A2A_RECONCILE_MINUTES", "60")))
    reconcile_fix: bool = field(default_factory=lambda: _env("A2A_RECONCILE_FIX", "1") == "1")

    # search hotels while the flight search runs (Temporal engine, rule-based orchestrator)
    parallel_search: bool = field(default_factory=lambda: _env("A2A_PARALLEL_SEARCH", "0") == "1")
    # seconds that each made-up supplier search takes, for measurements and demos
    supplier_delay: float = field(
        default_factory=lambda: float(_env("A2A_SUPPLIER_DELAY_SECONDS", "0")))

    # ---- two regions (docs/REGIONS.md): this one's name, and the supplier that holds the bookings
    region: str = field(default_factory=lambda: _env("A2A_REGION", ""))
    supplier_url: str = field(default_factory=lambda: _env("A2A_SUPPLIER_URL", ""))
    supplier_key: str = field(default_factory=lambda: _env("A2A_SUPPLIER_KEY", ""), repr=False)

    # port of a worker's /metrics page (docs/MONITORING.md); 0 = none. The others have a server
    metrics_port: int = field(default_factory=lambda: int(_env("A2A_METRICS_PORT", "0")))

    flight_port: int = 8001
    hotel_port: int = 8002
    help_port: int = 8003

    # ---- RAG help desk (LangChain + Qdrant + FastEmbed; see docs/RAG.md)
    rag_enabled: bool = field(default_factory=lambda: os.environ.get("A2A_RAG", "1") != "0")
    # where the Qdrant collection and the downloaded embedding models live
    rag_dir: str = field(default_factory=_default_rag_dir)
    # "auto": Sonnet answers in --mode claude, extractive (offline) answers otherwise
    rag_llm: str = field(default_factory=lambda: _env("A2A_RAG_LLM", "auto"))
    rag_model: str = field(default_factory=lambda: _env("A2A_RAG_MODEL", "claude-sonnet-5-5"))
    embed_model: str = field(default_factory=lambda: _env("A2A_EMBED_MODEL", "BAAI/bge-small-en-v1.5"))
    rag_hybrid: bool = field(default_factory=lambda: os.environ.get("A2A_RAG_HYBRID", "1") != "0")
    rag_top_k: int = field(default_factory=lambda: int(_env("A2A_RAG_TOP_K", "4")))

    @property
    def call_seconds(self) -> int:
        return self.call_timeout or (240 if self.mode == "claude" else 15)

    @property
    def rag_uses_llm(self) -> bool:
        if self.rag_llm == "auto":
            return self.mode == "claude"
        return self.rag_llm in ("sonnet", "claude", "llm")
