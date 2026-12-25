"""Plans with any agents: order, data between agents, people, and nothing left half done."""
import asyncio
import os
import uuid
from contextlib import asynccontextmanager
from types import SimpleNamespace as NS

import pytest

pytest.importorskip("temporalio")

from temporalio.client import WorkflowFailureError, WorkflowUpdateFailedError  # noqa: E402
from temporalio.testing import WorkflowEnvironment  # noqa: E402
from temporalio.worker import Replayer  # noqa: E402

from examples.order.agents import BUILDERS  # noqa: E402
from travel_a2a.a2a import (A2AClient, A2AError, A2AServer, AgentCard, BaseAgent, InProcessTransport,  # noqa: E402
                            Message, Part, TaskState)
from travel_a2a.a2a.server import BUSY, INTERNAL_ERROR  # noqa: E402
from travel_a2a.agents.action import ActionAgent, Question  # noqa: E402
from travel_a2a.config import Settings  # noqa: E402
from travel_a2a.temporal import AgentWorkflow, Answer, PlanParams, Repair, Step, TripWorkflow, read_plan  # noqa: E402
from travel_a2a.temporal.attention import look  # noqa: E402
from travel_a2a.temporal.plan import PlanError, fill  # noqa: E402
from travel_a2a.temporal.plan_cli import load_agents, load_plan  # noqa: E402
from travel_a2a.temporal.worker import make_worker  # noqa: E402

PLAN = "examples/order/plan.json"


# ---------------------------------------------------------------- plans (no Temporal)
def test_references_keep_their_type_and_mix_with_text():
    known = {"a": {"n": 3, "deep": {"x": "y"}}}
    assert fill({"n": "{a.n}", "t": "n={a.n} {a.deep.x} {not json}", "l": ["{a.deep}"]}, known) == {
        "n": 3, "t": "n=3 y {not json}", "l": [{"x": "y"}]}
    with pytest.raises(PlanError, match="a.gone"):
        fill("{a.gone}", known)


@pytest.mark.parametrize("steps, problem", [
    ([], "1 to"),
    ([dict(name="a", agent="x", text="{b.id}")], "no step"),
    ([dict(name="a", agent="x", text="{b.id}"), dict(name="b", agent="x", text="{a.id}")], "wait for each other"),
    ([dict(name="a", agent="x", text="t"), dict(name="a", agent="x", text="t")], "same name"),
    ([dict(name="a", agent="x")], "neither"),
    ([dict(name="result", agent="x", text="t")], "can't be the name"),
    ([dict(name="a", agent="x", text="{input.gone}")], "input.gone"),
    ([dict(name="a", agent="x", text="t", undo={"id": "{a.id}"})], "undo of a"),
    ([dict(name="a", agent="x", text="t", colour="red")], "unknown field"),
])
def test_a_wrong_plan_is_refused_before_anything_happens(steps, problem):
    with pytest.raises(PlanError, match=problem):
        read_plan({"steps": steps})


def test_agents_file(tmp_path, monkeypatch):
    f = tmp_path / "agents.json"
    f.write_text('{"crm": {"url": "https://crm.example", "token_env": "CRM_TOKEN"}}')
    monkeypatch.delenv("CRM_TOKEN", raising=False)
    with pytest.raises(SystemExit, match="CRM_TOKEN"):
        load_agents(str(f))
    monkeypatch.setenv("CRM_TOKEN", "secret-secret-secret")
    assert load_agents(str(f))["crm"].transport.base_url == "https://crm.example"
    f.write_text('{"flight": {"url": "https://crm.example"}}')
    with pytest.raises(SystemExit, match="flight"):
        load_agents(str(f))


# ------------------------------------------------------------------------ workflow
class Line:
    """The connection to an agent. ``faults`` are used up one by one: "down" (nothing arrives),
    "busy", or "lost" (the work is done, but the reply never comes)."""

    def __init__(self, agent, foreign=False):
        self.agent, self.faults, self.sent = agent, [], 0
        agent.card.settles = not foreign        # foreign: without our extension
        self._to = InProcessTransport(A2AServer(agent))

    def fetch_card(self):
        return self._to.fetch_card()

    def rpc(self, payload):
        fault = self.faults.pop(0) if self.faults else None
        if fault == "down":
            raise A2AError(INTERNAL_ERROR, "cannot reach it") from ConnectionRefusedError()
        if fault == "busy":
            return {"error": {"code": BUSY, "message": "busy"}}
        self.sent += payload["method"] == "SendMessage"
        done = self._to.rpc(payload)
        if fault == "lost":
            raise A2AError(INTERNAL_ERROR, "the reply was lost")
        return done


class Chatty(BaseAgent):
    """An agent of somebody else: only text, no tasks to speak of, no extension."""

    def __init__(self, state=TaskState.COMPLETED):
        self.card = AgentCard("Chatty", "talks", [], settles=False)
        self.state, self.heard = state, []

    def process(self, task, message, turn):
        self.heard.append(message.text)
        self.respond(task, f"I heard: {message.text}", self.state)


@asynccontextmanager
async def world():
    async with await WorkflowEnvironment.start_local(
            dev_server_existing_path=os.environ.get("TEMPORAL_DEV_SERVER_PATH"),
            dev_server_log_level="error") as env:
        workers = []

        async def new(foreign=(), **more):
            lines = {n: Line(b(), n in foreign) for n, b in BUILDERS.items()}
            lines.update({n: a if isinstance(a, Line) else Line(a, not a.card.settles) for n, a in more.items()})
            queue = f"q-{uuid.uuid4().hex[:8]}"
            worker = make_worker(env.client, {n: A2AClient(line) for n, line in lines.items()}, queue,
                                 settings=Settings(database_url="", rag_enabled=False, breaker_seconds=1))
            await worker.__aenter__()
            workers.append(worker)

            async def start(plan, **limits):
                for k, v in {"retry_seconds": 3, "call_timeout_seconds": 3, **limits}.items():
                    setattr(plan, k, v)
                return await env.client.start_workflow(AgentWorkflow.run, plan, id=f"plan-{uuid.uuid4().hex[:8]}",
                                                       task_queue=queue)

            def standing():
                return {n: len(line.agent.records.standing()) for n, line in lines.items()
                        if hasattr(line.agent, "records")}
            return NS(lines=lines, start=start, standing=standing)
        try:
            yield NS(client=env.client, new=new)
        finally:
            await asyncio.gather(*(w.__aexit__(None, None, None) for w in workers))


def order(**given):
    return load_plan(PLAN, [f"{k}={v}" for k, v in given.items()])


async def ended(handle):
    return await asyncio.wait_for(handle.result(), 45)


async def until(handle, ready):
    for _ in range(300):
        status = await handle.query(AgentWorkflow.status)
        if ready(status):
            return status
        await asyncio.sleep(0.1)
    raise AssertionError(status)


NOTHING = {"warehouse": 0, "payment": 0, "shipping": 0}
ALL = {"warehouse": 1, "payment": 1, "shipping": 1}


async def works(w):
    r = await ended(await (t := await w.new()).start(order()))
    assert r.outcome == "completed" and t.standing() == ALL
    assert r.results["parcel"]["reservation"] == r.results["stock"]["id"]      # from agent to agent


async def is_rolled_back(w):
    t = await w.new()
    r = await ended(await t.start(order(to="Atlantis")))
    assert r.outcome == "rolled_back" and r.undone == ["payment", "stock"] and t.standing() == NOTHING
    assert "Atlantis" in r.reason and r.results == {}


async def lost_reply(w):
    t = await w.new()
    t.lines["payment"].faults = ["lost"]
    r = await ended(await t.start(order()))
    assert r.outcome == "completed" and t.standing() == ALL


async def lost_for_long_then_settled(w):
    """Every retry fails, so the workflow asks what became of the message, and it did go through."""
    t = await w.new()
    t.lines["payment"].faults = ["lost"] + ["down"] * 2
    r = await ended(await t.start(order(), retry_seconds=0, call_timeout_seconds=1))
    assert t.standing() in (ALL, NOTHING) and len(t.lines["payment"].agent.records.all) == 1
    assert r.outcome == ("completed" if t.standing() == ALL else "rolled_back")


async def foreign_not_reached(w):
    """Nothing arrived, so even a foreign agent may be asked again."""
    t = await w.new(foreign=("payment",))
    t.lines["payment"].faults = ["down", "busy"]
    r = await ended(await t.start(order(), retry_seconds=10))
    assert r.outcome == "completed" and t.standing() == ALL and t.lines["payment"].sent == 1


async def foreign_lost_reply(w):
    """Nobody can say whether the customer was charged: never charge twice, tell a person."""
    t = await w.new(foreign=("payment",))
    t.lines["payment"].faults = ["lost"]
    h = await t.start(order())
    s = await until(h, lambda s: s["todo"] and s["undone"])
    assert "payment" in s["todo"][0] and s["undone"] == ["stock"] and t.lines["payment"].sent == 1
    for _ in range(100):        # the list of workflows follows a moment later
        mine = [x for x in (await look(w.client)).trips if x.id == h.id]
        if mine:
            break
        await asyncio.sleep(0.1)
    assert mine[0].needs == "person"
    with pytest.raises(WorkflowUpdateFailedError):
        await h.execute_update(AgentWorkflow.repair, Repair("close", "Grace"))
    # as temporal-repair does it
    trip = w.client.get_workflow_handle_for(TripWorkflow.run, h.id)
    assert "closed" in await trip.execute_update(TripWorkflow.repair, Repair("close", "Grace", "refunded by hand"))
    assert (await ended(h)).outcome == "closed"


async def undo_needs_patience(w):
    t = await w.new()
    h = await t.start(order(item="desk", to="Atlantis"))
    await until(h, lambda s: "payment" in s["waiting"])
    t.lines["warehouse"].faults = ["down"] * 5
    await h.execute_update(AgentWorkflow.answer, Answer("payment", "Grace", approved=True))
    r = await ended(h)
    assert r.outcome == "rolled_back" and t.standing() == NOTHING


async def approval_rejected(w):
    t = await w.new()
    h = await t.start(order(item="desk"))
    await until(h, lambda s: "payment" in s["waiting"])
    with pytest.raises(WorkflowUpdateFailedError):
        await h.execute_update(AgentWorkflow.answer, Answer("payment", "Grace", text="sure"))
    await h.execute_update(AgentWorkflow.answer, Answer("payment", "Grace", approved=False))
    r = await ended(h)
    assert r.outcome == "rolled_back" and t.standing() == NOTHING and "rejected by Grace" in r.notes[0]


async def canceled_while_waiting(w):
    t = await w.new()
    h = await t.start(order(item="desk"))
    await until(h, lambda s: "payment" in s["waiting"])
    await h.execute_update(AgentWorkflow.cancel, "Ada")
    r = await ended(h)
    assert r.outcome == "canceled" and t.standing() == NOTHING


async def nobody_answers(w):
    t = await w.new()
    r = await ended(await t.start(order(item="desk"), answer_timeout_seconds=1))
    assert r.outcome == "rolled_back" and "in time" in r.reason and t.standing() == NOTHING


async def question_and_text_agents(w):
    def greet(data, key):
        if not data.get("answer"):
            raise Question("Which name?")
        return {"name": data["answer"]}
    chatty = Chatty()
    t = await w.new(greeter=ActionAgent("Greeter", "greets", {"greet": greet}), chatty=chatty)
    h = await t.start(PlanParams([Step("who", "greeter", data={"action": "greet"}),
                                  Step("talk", "chatty", "Hello {who.name}"),
                                  Step("extra", "greeter", data={"action": "gone"}, optional=True),
                                  Step("after", "chatty", "{extra.name}", optional=True)]))
    await until(h, lambda s: "who" in s["waiting"])
    await h.execute_update(AgentWorkflow.answer, Answer("who", "Grace", text="Ada"))
    r = await ended(h)
    assert r.outcome == "completed" and r.results["talk"]["reply"] == "I heard: Hello Ada"
    assert chatty.heard == ["Hello Ada"] and "extra failed" in r.notes[0]


async def bare_message(w):
    class Bare(Line):
        def rpc(self, payload):
            m = Message(role="ROLE_AGENT", parts=[Part.of_text("hi"), Part.of_data({"n": 7})])
            return {"result": {"message": m.to_dict()}}
    t = await w.new(bare=Bare(Chatty(), foreign=True))
    r = await ended(await t.start(PlanParams([Step("a", "bare", "hello")])))
    assert r.results["a"] == {"reply": "hi", "n": 7}


async def takes_too_long(w):
    """An agent that keeps working is told to stop, and the work before it is undone."""
    t = await w.new(slow=Chatty(TaskState.SUBMITTED))
    plan = order()
    plan.steps[2] = Step("parcel", "slow", "ship it", needs=["payment"])
    r = await ended(await t.start(plan, work_timeout_seconds=1))
    assert r.outcome == "rolled_back" and "too long" in r.reason and t.standing() == NOTHING


async def finishes_later(w):
    class Later(Line):
        def rpc(self, payload):
            if payload["method"] == "GetTask":
                self.agent.looked = getattr(self.agent, "looked", 0) + 1
                answer = super().rpc(payload)
                answer["result"]["status"]["state"] = "TASK_STATE_COMPLETED"
                return answer
            return super().rpc(payload)
    slow = Chatty(TaskState.SUBMITTED)
    t = await w.new(slow=Later(slow, foreign=True))
    r = await ended(await t.start(PlanParams([Step("a", "slow", "go")])))
    assert r.outcome == "completed" and slow.looked == 1


async def gone_while_working(w):
    """Its task is not forgotten: as soon as the agent is back, it is told to stop."""
    slow = Chatty(TaskState.SUBMITTED)
    t = await w.new(slow=slow)
    line = t.lines["slow"]
    h = await t.start(PlanParams([Step("a", "slow", "go")]), work_timeout_seconds=2)
    await until(h, lambda s: line.sent)
    line.faults = ["down"] * 1000
    s = await until(h, lambda s: s["todo"])
    assert "what became of a" in s["todo"][0]
    line.faults = []
    assert (await ended(h)).outcome == "rolled_back"
    tasks = A2AClient(InProcessTransport(line._to.server)).list_tasks()
    assert [x.state for x in tasks] == [TaskState.CANCELED]


async def unknown_agent(w):
    t = await w.new()
    plan = order()
    plan.steps[2].agent = "nobody"
    with pytest.raises(WorkflowFailureError) as e:
        await ended(await t.start(plan))
    assert "nobody" in str(e.value.__cause__.__cause__) and t.standing() == NOTHING


async def no_way_to_undo(w):
    t = await w.new()
    plan = order(to="Atlantis")
    plan.steps[0].undo = None
    r = await ended(await t.start(plan))
    assert r.undone == ["payment"] and "stock" in r.results and any("stock stands" in n for n in r.notes)


def test_plans():
    """All cases at the same time, each with its own agents and worker; then all are replayed."""
    cases = [works, is_rolled_back, lost_reply, lost_for_long_then_settled, foreign_not_reached,
             foreign_lost_reply, undo_needs_patience, approval_rejected, canceled_while_waiting, nobody_answers,
             question_and_text_agents, bare_message, takes_too_long, finishes_later,
             gone_while_working, unknown_agent, no_way_to_undo]

    async def go():
        async with world() as w:
            found = await asyncio.gather(*(c(w) for c in cases), return_exceptions=True)
            failed = {c.__name__: repr(r)[:900] for c, r in zip(cases, found) if isinstance(r, BaseException)}
            assert not failed, "\n".join(f"{k}: {v}" for k, v in failed.items())
            replayer, n = Replayer(workflows=[AgentWorkflow]), 0
            async for p in w.client.list_workflows("WorkflowType = 'AgentWorkflow'"):
                await replayer.replay_workflow(await w.client.get_workflow_handle(p.id).fetch_history())
                n += 1
            assert n >= len(cases) - 1
    asyncio.run(go())
