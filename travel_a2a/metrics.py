"""Numbers for Prometheus: how often agents are called, how long they take, how it ends.

They hold no names, no message text and no trip IDs. Without the prometheus-client package
everything here does nothing. The alert rules are in deploy/distributed/monitoring/rules.yml.
"""
from __future__ import annotations

import time
from contextlib import contextmanager
from typing import Any, Iterator

try:
    from prometheus_client import (CONTENT_TYPE_LATEST, REGISTRY, Counter, Gauge, Histogram,
                                   generate_latest, start_http_server)
except ImportError:                                     # pragma: no cover
    REGISTRY = None                                     # type: ignore[assignment]


class _Nothing:
    def labels(self, *args: Any, **kwargs: Any) -> "_Nothing":
        return self

    def _ignore(self, *args: Any, **kwargs: Any) -> None:
        pass

    inc = observe = set = clear = _ignore


def _make(kind: str, name: str, text: str, *labels: str, **how: Any) -> Any:
    if REGISTRY is None:
        return _Nothing()
    return {"counter": Counter, "gauge": Gauge, "histogram": Histogram}[kind](name, text, labels, **how)


# 5 is the limit of the alert AgentSlow; it is exact only at one of these numbers
SECONDS = (0.05, 0.1, 0.25, 0.5, 1, 2, 4, 5, 8, 15, 30, 60, 120)
AGENT_CALLS = _make("counter", "travel_agent_calls_total",
                    "Calls to an agent. ok | rejected (it said no) | failed (no usable answer) | "
                    "skipped (breaker open)", "agent", "outcome")
AGENT_SECONDS = _make("histogram", "travel_agent_call_seconds", "How long an agent took to answer",
                      "agent", buckets=SECONDS)
BREAKER_OPEN = _make("gauge", "travel_breaker_open", "1 while this worker does not call the agent", "agent")
TURNS = _make("counter", "travel_turns_total", "Chat messages, by HTTP status of the answer", "status")
TURN_SECONDS = _make("histogram", "travel_turn_seconds", "How long a traveller waited for an answer",
                     buckets=SECONDS)
for _status in ("200", "503"):      # so that the first error counts as a change, from 0 to 1
    TURNS.labels(_status)


def expect_agent(agent: str) -> None:
    """The same for the calls to an agent."""
    for outcome in ("ok", "rejected", "failed", "skipped"):
        AGENT_CALLS.labels(agent, outcome)
    AGENT_SECONDS.labels(agent)


AGENT_READY = _make("gauge", "travel_agent_ready", "1 if this copy of an agent can work")


@contextmanager
def turn() -> Iterator[None]:
    """Times one chat message of a traveller."""
    began, status = time.monotonic(), 200
    try:
        yield
    except Exception as e:
        status = getattr(e, "status_code", 503)
        raise
    finally:
        TURNS.labels(str(status)).inc()
        TURN_SECONDS.observe(time.monotonic() - began)


def page() -> tuple[bytes, str]:
    """(body, content type) of a /metrics page."""
    return (b"", "text/plain") if REGISTRY is None else (generate_latest(), CONTENT_TYPE_LATEST)


def serve(port: int) -> None:
    """A /metrics page for a program that has no HTTP server of its own. 0: none."""
    if port and REGISTRY is not None:
        start_http_server(port)
