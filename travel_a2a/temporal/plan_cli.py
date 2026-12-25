"""Commands for plans with any agents (wired up in main.py)."""
from __future__ import annotations

import asyncio
import json
import os
import re
import uuid
from pathlib import Path

from temporalio.client import Client, WorkflowFailureError, WorkflowUpdateFailedError
from temporalio.service import RPCError

from ..a2a import A2AClient, A2AServer, HttpTransport
from .activities import LANES
from .agent_workflow import AgentWorkflow, Answer, PlanResult
from .plan import PlanError, PlanParams, read_plan
from .workflow import TASK_QUEUE


def load_agents(path: str, tracer=None) -> dict[str, A2AClient]:
    """From a JSON file: ``{"name": {"url": "https://...", "token_env": "NAME_OF_A_VARIABLE"}}``.
    The token itself stays out of the file."""
    agents = {}
    for name, a in json.loads(Path(path).read_text(encoding="utf-8")).items():
        if not re.fullmatch(r"[A-Za-z][\w-]{0,49}", name) or name in LANES:
            raise SystemExit(f"{path}: {name!r} can't be the name of an agent")
        if not isinstance(a, dict) or not str(a.get("url", "")).startswith(("http://", "https://")):
            raise SystemExit(f"{path}: {name} needs a url that begins with http:// or https://")
        token = os.environ.get(a["token_env"], "") if a.get("token_env") else ""
        if a.get("token_env") and not token:
            raise SystemExit(f"{path}: the variable {a['token_env']} for {name} is not set")
        agents[name] = A2AClient(HttpTransport(a["url"], token=token), tracer, caller="AgentWorkflow")
    return agents


def load_plan(path: str, given: list[str] = ()) -> PlanParams:
    """``given``: name=value; a value that is JSON, such as 3 or true, keeps its type."""
    values = {}
    for pair in given:
        name, equals, value = pair.partition("=")
        if not equals:
            raise SystemExit(f"--input {pair}: expected name=value")
        try:
            values[name] = json.loads(value)
        except ValueError:
            values[name] = value
    try:
        return read_plan(json.loads(Path(path).read_text(encoding="utf-8")), values)
    except (PlanError, ValueError) as e:
        raise SystemExit(f"{path}: {e}") from None


async def start_plan(client: Client, plan: PlanParams, plan_id: str = "", task_queue: str = TASK_QUEUE):
    return await client.start_workflow(AgentWorkflow.run, plan, id=plan_id or f"plan-{uuid.uuid4().hex[:8]}",
                                       task_queue=task_queue)


def print_result(r: PlanResult) -> None:
    print(f"Outcome: {r.outcome}" + (f" ({r.reason})" if r.reason else ""))
    for step, result in r.results.items():
        print(f"  {step}: {json.dumps(result)}")
    if r.undone:
        print(f"  undone: {', '.join(r.undone)}")
    for note in r.notes:
        print(f"  note: {note}")


async def run_plan(args) -> None:
    client = await Client.connect(args.address)
    try:
        if args.command == "temporal-plan":
            handle = await start_plan(client, load_plan(args.plan, args.input), args.id or "")
            print(f"Started {handle.id}. It goes on without this window.", flush=True)
            waiting = asyncio.create_task(_tell_waiting(handle))
            try:
                print_result(await handle.result())
            finally:
                waiting.cancel()
            return
        handle = client.get_workflow_handle_for(AgentWorkflow.run, args.id)
        if args.cancel:
            print(await handle.execute_update(AgentWorkflow.cancel, args.by))
        elif args.step:
            print(await handle.execute_update(AgentWorkflow.answer, Answer(
                args.step, args.by, args.text, True if args.approve else False if args.reject else None)))
        else:
            print(json.dumps(await handle.query(AgentWorkflow.status), indent=2))
    except (WorkflowFailureError, WorkflowUpdateFailedError) as e:
        raise SystemExit(f"Not done: {_root(e)}") from None
    except RPCError as e:
        raise SystemExit(f"Not done: {e.message}") from None


def _root(e: BaseException) -> BaseException:
    while e.__cause__:
        e = e.__cause__
    return e


async def _tell_waiting(handle) -> None:
    told: dict = {}
    while True:
        waiting = (await handle.query(AgentWorkflow.status))["waiting"]
        for step, w in waiting.items():
            if told.get(step) != w:
                how = "--approve or --reject" if w["approval"] else '--text "..."'
                print(f"{step} waits for a person: {w['question']}\n"
                      f"  -> temporal-plan-status --id {handle.id} --step {step} {how} --by YOU", flush=True)
        told = waiting
        await asyncio.sleep(1)


async def run_plan_demo(settings) -> None:
    """Three agents on three HTTP ports, and two orders: one works, one is rolled back."""
    from temporalio.testing import WorkflowEnvironment

    from examples.order.agents import BUILDERS

    from ..a2a.http import serve_in_background
    from .worker import make_worker
    folder = Path(__file__).resolve().parents[2] / "examples" / "order"
    agents = {name: build() for name, build in BUILDERS.items()}
    servers = {name: serve_in_background(A2AServer(a)) for name, a in agents.items()}
    remotes = {name: A2AClient(HttpTransport("http://%s:%s" % s.server_address[:2])) for name, s in servers.items()}
    print("Starting a local Temporal dev server (first run downloads the Temporal CLI)...")
    async with await WorkflowEnvironment.start_local() as env:
        async with make_worker(env.client, remotes, settings=settings):
            for title, given in (("Two lamps to London", []),
                                 ("Two desks to Atlantis: a person approves $600, then shipping refuses",
                                  ["item=desk", "to=Atlantis"])):
                print(f"\n== {title}")
                handle = await start_plan(env.client, load_plan(str(folder / "plan.json"), given))
                result = asyncio.create_task(handle.result())
                while not result.done():
                    for step, w in (await handle.query(AgentWorkflow.status))["waiting"].items():
                        print(f"{w['question']} -> approved")
                        await handle.execute_update(AgentWorkflow.answer, Answer(step, "Grace", approved=True))
                    await asyncio.sleep(0.2)
                print_result(result.result())
    print("\nStill standing at the agents: " + "; ".join(
        f"{name} {', '.join(a.records.standing()) or 'nothing'}" for name, a in agents.items()))
