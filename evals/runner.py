"""Play saved conversations through the real workflow, activities and agents."""
from __future__ import annotations

import asyncio
import json
import os
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from temporalio.client import Client
from temporalio.testing import WorkflowEnvironment

from travel_a2a import rag
from travel_a2a.a2a import A2AClient, A2AServer, InProcessTransport
from travel_a2a.agents import build_flight_agent, build_help_agent, build_hotel_agent
from travel_a2a.config import Settings
from travel_a2a.events import EventHub, EventTracer
from travel_a2a.storage import MemoryStorage
from travel_a2a.temporal import Decision, TripParams, TripWorkflow
from travel_a2a.temporal.worker import make_worker

from .fakes import BadConnection, ScriptedClaude, Switch, SwitchableStorage, hash_embeddings
from .score import Check, Observed, score

CASES = Path(__file__).parent / "cases"
AT_ONCE = 4                     # cases running at the same time
CASE_TIMEOUT = 60
KEYS = {"description", "setup", "models", "turns", "expect"}
SETUP_KEYS = {"approval_over_usd", "max_tokens", "max_cost_usd", "down", "help", "parallel_search",
              "lost_replies", "hold_seconds", "idle_seconds"}


@dataclass
class Result:
    case: str
    checks: list[Check] = field(default_factory=list)
    seen: Observed | None = None
    seconds: float = 0.0
    skipped: str = ""
    error: str = ""

    @property
    def ok(self) -> bool:
        return not self.error and all(c.ok for c in self.checks)


def load_cases(names: list[str] | None = None, folder: Path = CASES) -> dict[str, dict]:
    cases = {}
    for path in sorted(folder.glob("*.json")):
        case = json.loads(path.read_text(encoding="utf-8"))
        unknown = (set(case) - KEYS) | (set(case.get("setup", {})) - SETUP_KEYS)
        if unknown:
            raise ValueError(f"{path.name}: unknown keys {sorted(unknown)}")
        cases[path.stem] = case
    missing = set(names or []) - set(cases)
    if missing:
        raise ValueError(f"no such case: {', '.join(sorted(missing))}")
    return {n: c for n, c in cases.items() if not names or n in names}


def _settings(setup: dict, scripted: bool) -> Settings:
    """Everything that matters is set here, so the caller's environment can't change a
    result, reach a real database or call the real API."""
    return Settings(mode="claude" if scripted else "mock", database_url="", rag_enabled=False,
                    approval_over_usd=setup.get("approval_over_usd", 0),
                    breaker_seconds=2)


class _Path:
    """Records the agent calls: ``hotel``, ``flight:cancel_booking``, ``hotel:down`` ..."""

    def __init__(self) -> None:
        self.steps: list[str] = []

    def wrap(self, key: str, client: Any) -> Any:
        steps = self.steps

        class Recorded:
            card = client.card

            def send_message(self, text: str, data: dict | None = None, **kwargs: Any) -> Any:
                action = "down" if client.down else (data or {}).get("action")
                steps.append(f"{key}:{action}" if action else key)
                return client.send_message(text, data, **kwargs)

            def ping(self) -> None:     # not part of the path: how often depends on timing
                client.ping()

            def cancel_task(self, *args: Any, **kwargs: Any) -> Any:
                steps.append(f"{key}:cancel_task")
                return client.cancel_task(*args, **kwargs)

            def settle_message(self, *args: Any, **kwargs: Any) -> Any:
                steps.append(f"{key}:settle")
                return client.settle_message(*args, **kwargs)
        return Recorded()


def _knowledge_base() -> Any:
    from travel_a2a.rag.loaders import load_help_guides
    from travel_a2a.rag.store import KnowledgeBase, ingest
    kb = KnowledgeBase(hash_embeddings(), path=None, collection=f"eval{uuid.uuid4().hex[:8]}")
    ingest(kb, load_help_guides())
    return kb


async def run_case(client: Client, name: str, case: dict) -> Result:
    started = time.monotonic()
    result = Result(name)
    setup = case.get("setup", {})
    if setup.get("help") and not rag.available():
        result.skipped = "needs the RAG packages"
        return result
    try:
        result.seen = await asyncio.wait_for(_play(client, name, case, setup), CASE_TIMEOUT)
        result.checks = score(case["expect"], result.seen)
    except Exception as e:              # a broken case must not hide the other results
        result.error = f"{type(e).__name__}: {e}"
    result.seconds = round(time.monotonic() - started, 1)
    return result


async def _play(client: Client, name: str, case: dict, setup: dict) -> Observed:
    scripts = {who: ScriptedClaude(who, steps) for who, steps in case.get("models", {}).items()}
    unknown = set(scripts) - {"orchestrator", "flight", "hotel"}
    if unknown:
        raise ValueError(f"no such model: {sorted(unknown)}")
    if "temporal" in setup.get("down", []):
        return await _play_page(case)
    hub, path, stores, services, remotes = EventHub(), _Path(), {}, {}, {}
    switches: dict[str, list[Any]] = {"database": []}
    hub.bind(asyncio.get_running_loop())

    def connect(key: str, client: Any) -> None:
        switch = Switch(client, down=key in setup.get("down", []))
        switches[key] = [switch]
        remotes[key] = path.wrap(key, switch)
    for key, build in (("flight", build_flight_agent), ("hotel", build_hotel_agent)):
        agent = build(_settings(setup, key in scripts), client=scripts.get(key))
        stores[key] = agent.bookings
        services[key] = agent.canceller.__self__
        agent.storage = SwitchableStorage(agent.storage)
        switches["database"].append(agent.storage)
        remote = A2AClient(InProcessTransport(A2AServer(agent)), EventTracer(hub))
        if key in setup.get("lost_replies", {}):
            remote = BadConnection(remote, setup["lost_replies"][key])
        connect(key, remote)
    kb = None
    if setup.get("help"):
        kb = await asyncio.to_thread(_knowledge_base)
        agent = build_help_agent(_settings(setup, False), kb_factory=lambda: kb)
        agent.storage = MemoryStorage()
        connect("help", A2AClient(InProcessTransport(A2AServer(agent))))

    queue = f"eval-{name}-{uuid.uuid4().hex[:6]}"
    orchestrator = scripts.get("orchestrator")
    replies = []
    try:
        async with make_worker(client, remotes, queue, settings=_settings(setup, bool(orchestrator)),
                               llm_client=orchestrator, sink=hub):
            trip = await client.start_workflow(
                TripWorkflow.run, id=queue, task_queue=queue, arg=TripParams(
                    orchestrator="claude" if orchestrator else "rules",
                    help_desk="help" in remotes, call_attempts=2, max_tokens=setup.get("max_tokens", 0),
                    max_cost_usd=setup.get("max_cost_usd", 0),
                    hold_seconds=setup.get("hold_seconds", 7200),
                    idle_timeout_seconds=setup.get("idle_seconds", 1800),
                    parallel_search=setup.get("parallel_search", False)))
            for turn in case["turns"]:
                if "change_offers" in turn:     # {agent: {offer id: price factor or null}}
                    for key, changes in turn["change_offers"].items():
                        services[key].market.changes.update(changes)
                    continue
                if "break" in turn or "repair" in turn:     # agents, or "database"
                    (kind, names), = turn.items()
                    for switch in (s for name in names for s in switches[name]):
                        switch.down = kind == "break"
                    continue
                if "wait_for" in turn:          # a notice: the trip went on by itself
                    replies.append(await _notice(hub, queue, turn["wait_for"]))
                    continue
                replies.append(await _take(trip, turn, replies[-1] if replies else ""))
            status = await trip.query(TripWorkflow.status)
            if status["outcome"] != "open":
                await trip.result()
            else:
                await trip.terminate("eval finished")
    finally:
        if kb is not None:
            kb.close()

    problems = [p for s in scripts.values() for p in s.problems]
    problems += [f"{who}: {s.unused()} saved replies were not used"
                 for who, s in scripts.items() if s.unused()]
    return Observed(outcome=status["outcome"], path=path.steps, replies=replies,
                    bookings=[b for s in stores.values() for b in s.all()],
                    model_calls={who: s.calls for who, s in scripts.items()},
                    usage=status["usage"], pending=bool(status["pending_approval"]),
                    problems=problems)


async def _notice(hub: EventHub, trip_id: str, text: str) -> str:
    for _ in range(300):
        for event in hub.history(trip_id):
            if event["type"] == "notice" and text in event["text"]:
                return event["text"]
        await asyncio.sleep(0.1)
    raise ValueError(f"no notice with {text!r}")


async def _play_page(case: dict) -> Observed:
    """Temporal is down, so there is no trip: what does the web page's server say?"""
    import httpx

    from travel_a2a.web.app import create_app
    nobody = await Client.connect("127.0.0.1:9", lazy=True)
    app = create_app(nobody, EventHub(), settings=_settings({}, False))
    path, replies = [], []
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://eval") as page:
        for turn in case["turns"]:
            (_, url), = turn.items()
            method = "GET" if "get" in turn else "POST"
            r = await page.request(method, url, json={"text": "hello"} if method == "POST" else None)
            path.append(f"{method} {url}: {r.status_code}")
            replies.append(r.text)
    return Observed(outcome="unavailable", path=path, replies=replies, bookings=[], model_calls={},
                    usage={"tokens": 0, "cost_usd": 0.0})


async def _take(trip: Any, turn: dict, last: str) -> str:
    """One step: ``{"user": text}``, ``{"approve": true|false}`` or ``{"cancel_trip": true}``.
    (``_play`` handles the steps that aren't from a person.)"""
    (kind, value), = turn.items()
    if kind == "user":
        return await trip.execute_update(TripWorkflow.chat, value)
    if kind == "approve":
        pending = (await trip.query(TripWorkflow.status))["pending_approval"]
        if not pending:
            raise ValueError("nothing is waiting for approval at this step; the last reply was "
                             f"{last!r}")
        return await trip.execute_update(
            TripWorkflow.decide, Decision(pending["request_id"], value, "eval"))
    if kind == "cancel_trip":
        return await trip.execute_update(TripWorkflow.cancel_trip)
    raise ValueError(f"unknown step {kind!r}")


async def run_all(cases: dict[str, dict]) -> list[Result]:
    async with await WorkflowEnvironment.start_local(
            dev_server_existing_path=os.environ.get("TEMPORAL_DEV_SERVER_PATH"),
            dev_server_log_level="error") as env:
        slots = asyncio.Semaphore(AT_ONCE)

        async def one(name: str, case: dict) -> Result:
            async with slots:
                return await run_case(env.client, name, case)
        return list(await asyncio.gather(*(one(n, c) for n, c in cases.items())))
