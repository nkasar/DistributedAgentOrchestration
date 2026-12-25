"""Claude orchestrator inside TripWorkflow (fake LLM) and the web API on top of it."""
import asyncio
import json
import os
import uuid
from types import SimpleNamespace as NS

import pytest

pytest.importorskip("temporalio")
httpx = pytest.importorskip("httpx")
pytest.importorskip("fastapi")

from temporalio.testing import WorkflowEnvironment  # noqa: E402

from tests.test_claude_brain import FakeClaude, text, tool  # noqa: E402
from travel_a2a.config import Settings  # noqa: E402
from travel_a2a.events import EventHub, EventTracer  # noqa: E402
from travel_a2a.temporal import TripWorkflow  # noqa: E402
from travel_a2a.temporal.cli import DEMO_SCRIPT, start_trip  # noqa: E402
from travel_a2a.temporal.worker import build_remotes, make_worker  # noqa: E402

QUEUE = "test-travel-claude"


async def _env():
    return await WorkflowEnvironment.start_local(
        dev_server_existing_path=os.environ.get("TEMPORAL_DEV_SERVER_PATH"))


def relay_last_tool_result(msgs):
    out = json.loads(msgs[-1]["content"][0]["content"])
    return [text(f"[{out['agent']}] {out['reply']}")]


def ask(agent, message, id_, data=None):
    args = {"agent": agent, "message": message}
    if data:
        args["data"] = data
    return [tool("send_to_agent", args, id_)]


def test_claude_orchestrator_in_workflow_with_continue_as_new():
    fake = FakeClaude([
        ask("flight", DEMO_SCRIPT[0], "a"), relay_last_tool_result,          # turn 1
        ask("flight", "the cheapest", "b"), relay_last_tool_result,          # turn 2
        ask("flight", "Ada Lovelace", "c"), relay_last_tool_result,          # turn 3 (new run)
    ])

    async def scenario():
        async with await _env() as env:
            hub = EventHub()
            hub.bind(asyncio.get_running_loop())
            remotes = build_remotes(Settings(), tracer=EventTracer(hub))
            async with make_worker(env.client, remotes, QUEUE, llm_client=fake, sink=hub):
                trip_id = f"c-{uuid.uuid4().hex[:6]}"
                handle = await start_trip(env.client, trip_id, 1800, task_queue=QUEUE,
                                          orchestrator="claude", max_turns_per_run=2)
                r1 = await handle.execute_update(TripWorkflow.chat, DEMO_SCRIPT[0])
                assert "[flight]" in r1 and "1." in r1
                first_run = (await handle.query(TripWorkflow.status))["run_id"]
                await handle.execute_update(TripWorkflow.chat, "the cheapest")  # 2nd turn -> continue-as-new
                r3 = await handle.execute_update(TripWorkflow.chat, "Ada Lovelace")
                st = await handle.query(TripWorkflow.status)
            assert "Booked!" in r3
            assert st["runs_continued"] and st["run_id"] != first_run   # continued-as-new
            assert st["turns"] == 3 and st["bookings"]["flight"].startswith("FL")
            # The model saw the whole transcript, also after continue-as-new:
            assert fake.calls[4]["n_messages"] == 9
            assert all(isinstance(m["content"], (str, list)) for m in fake.calls[4]["messages"])
            assert fake.calls[0]["tools"][0]["name"] == "send_to_agent"
            kinds = [e["type"] for e in hub.history(trip_id)]
            assert "a2a_request" in kinds and "a2a_response" in kinds
    asyncio.run(scenario())


def test_web_api_full_trip_and_live_events():
    from travel_a2a.web.app import create_app

    async def scenario():
        async with await _env() as env:
            hub = EventHub()
            remotes = build_remotes(Settings(), tracer=EventTracer(hub))
            async with make_worker(env.client, remotes, QUEUE, sink=hub):
                app = create_app(env.client, hub, task_queue=QUEUE)
                transport = httpx.ASGITransport(app=app)
                async with httpx.AsyncClient(transport=transport, base_url="http://test") as c:
                    assert "Agent-to-Agent Travel" in (await c.get("/")).text
                    assert (await c.get("/healthz")).json() == {"status": "ok"}
                    # event ingest is off unless the worker runs in another process
                    assert (await c.post("/internal/events/x", json={})).status_code in (404, 405)
                    assert (await c.post("/api/trips", json={"orchestrator": "claude"})).status_code == 400
                    trip_id = (await c.post("/api/trips", json={})).json()["trip_id"]
                    for turn in DEMO_SCRIPT:
                        r = await c.post(f"/api/trips/{trip_id}/messages", json={"text": turn})
                        assert r.status_code == 200, r.text
                    body = r.json()
                    assert "Your itinerary" in body["reply"]
                    assert body["status"]["outcome"] == "completed"
                    assert (await c.post(f"/api/trips/{trip_id}/messages", json={"text": ""})).status_code == 422
                    assert (await c.get("/api/trips/web-nope")).status_code == 404
                    tr = (await c.get(f"/api/trips/{trip_id}/transcript")).json()["events"]
                    assert [e["text"] for e in tr if e["type"] == "user"] == DEMO_SCRIPT
            events = hub.history(trip_id)
            kinds = [e["type"] for e in events]
            assert kinds.count("user") == 5 and kinds.count("reply") == 5
            reqs = [e for e in events if e["type"] == "a2a_request"]
            assert {e["to"] for e in reqs} == {"Flight Agent", "Hotel Agent"}
            handoff = next(e for e in reqs if e["to"] == "Hotel Agent")
            assert handoff["data"]["city"] == "Paris"        # flight facts handed to the hotel agent
    asyncio.run(scenario())


def test_event_hub_fans_out_across_threads():
    async def scenario():
        hub = EventHub()
        hub.bind(asyncio.get_running_loop())
        hub.emit("t1", {"type": "x", "n": 0})                 # backlog before subscribing
        agen = hub.subscribe("t1")
        assert (await agen.__anext__())["n"] == 0
        await asyncio.to_thread(hub.emit, "t1", {"type": "x", "n": 1})   # from a worker thread
        assert (await asyncio.wait_for(agen.__anext__(), 2))["n"] == 1
        await agen.aclose()
    asyncio.run(scenario())


def test_block_to_dict_handles_sdk_and_plain_objects():
    from travel_a2a.brains.claude_brain import block_to_dict
    assert block_to_dict(NS(type="text", text="hi")) == {"type": "text", "text": "hi"}
    try:
        from anthropic.types import TextBlock
    except ImportError:
        return
    assert block_to_dict(TextBlock(type="text", text="hi")) == {"type": "text", "text": "hi"}
