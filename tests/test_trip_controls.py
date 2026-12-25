"""Limits, approvals and the event log in a whole trip (local Temporal dev server)."""
import asyncio
import os
import uuid
from contextlib import asynccontextmanager
from types import SimpleNamespace as NS

import pytest

pytest.importorskip("temporalio")
httpx = pytest.importorskip("httpx")
pytest.importorskip("fastapi")

from temporalio.client import WorkflowUpdateFailedError  # noqa: E402
from temporalio.testing import WorkflowEnvironment  # noqa: E402
from temporalio.worker import Replayer  # noqa: E402

from tests.test_claude_brain import FakeClaude, text  # noqa: E402
from tests.test_controls import reply_usage  # noqa: E402
from tests.test_temporal_claude_web import ask, relay_last_tool_result  # noqa: E402
from travel_a2a.config import Settings  # noqa: E402
from travel_a2a.eventlog import EventLog, with_log  # noqa: E402
from travel_a2a.events import EventHub, EventTracer  # noqa: E402
from travel_a2a.temporal import Decision, TripParams, TripWorkflow  # noqa: E402
from travel_a2a.temporal.cli import DEMO_SCRIPT  # noqa: E402
from travel_a2a.temporal.worker import build_remotes, make_worker  # noqa: E402
from travel_a2a.web.app import create_app  # noqa: E402

QUEUE = "test-controls"
CODE = "k" * 20


@asynccontextmanager
async def system(settings=None, fake=None):
    settings = settings or Settings()
    async with await WorkflowEnvironment.start_local(
            dev_server_existing_path=os.environ.get("TEMPORAL_DEV_SERVER_PATH")) as env:
        hub = EventHub()
        hub.bind(asyncio.get_running_loop())
        sink = with_log(hub, settings.database_url)
        remotes = build_remotes(settings, tracer=EventTracer(sink))
        async with make_worker(env.client, remotes, QUEUE, llm_client=fake, sink=sink):
            async def start(**params):
                return await env.client.start_workflow(
                    TripWorkflow.run, TripParams(**params), id=f"t-{uuid.uuid4().hex[:8]}",
                    task_queue=QUEUE)
            yield NS(client=env.client, hub=hub, start=start, settings=settings)


async def chat(handle, *texts):
    for t in texts:
        reply = await handle.execute_update(TripWorkflow.chat, t)
    return reply


async def pending(handle):
    return (await handle.query(TripWorkflow.status))["pending_approval"]


def test_approval_pauses_the_trip_and_then_it_goes_on():
    async def scenario():
        async with system(Settings(approval_over_usd=700)) as s:
            # continue-as-new after every turn: the waiting request must survive that
            h = await s.start(max_turns_per_run=1, idle_timeout_seconds=2)
            h = s.client.get_workflow_handle_for(TripWorkflow.run, h.id)
            reply = await chat(h, *DEMO_SCRIPT[:3])
            assert "a person has to approve" in reply
            await asyncio.sleep(3)              # longer than the idle timeout
            request = await pending(h)
            assert request["agent"] == "flight" and request["amount"] > 700
            assert "waiting for approval" in await chat(h, "I approve it")
            with pytest.raises(WorkflowUpdateFailedError):
                await h.execute_update(TripWorkflow.decide, Decision("wrong", True, "Kim"))
            reply = await h.execute_update(
                TripWorkflow.decide, Decision(request["request_id"], True, "Kim"))
            assert "Booked!" in reply and "How many nights" in reply    # straight on to the hotel
            assert await pending(h) is None
            reply = await chat(h, *DEMO_SCRIPT[3:])
            result = await h.result()
            assert result.outcome == "completed" and "approved by Kim" in result.notes[0]
            await Replayer(workflows=[TripWorkflow]).replay_workflow(await h.fetch_history())
    asyncio.run(scenario())


def test_rejection_and_undecided_approval():
    async def scenario():
        async with system(Settings(approval_over_usd=1)) as s:
            h = await s.start(approval_timeout_seconds=2)
            await chat(h, *DEMO_SCRIPT[:3])
            first = await pending(h)
            reply = await h.execute_update(
                TripWorkflow.decide, Decision(first["request_id"], False, "Kim"))
            assert "not approved" in reply
            await chat(h, "option 2")
            assert (await pending(h))["request_id"] != first["request_id"]
            result = await h.result()           # nobody decides
            assert result.outcome == "expired" and not result.bookings
            assert "nobody decided" in result.notes[-1]
    asyncio.run(scenario())


class SpendingClaude(FakeClaude):
    def _create(self, **kwargs):
        r = super()._create(**kwargs)
        r.model, r.usage = "claude-opus-5-5", reply_usage(input_tokens=1000, output_tokens=100)
        return r


def test_token_and_cost_limits_stop_the_model_calls():
    async def scenario():
        for limit in ({"max_tokens": 2000}, {"max_cost_usd": 0.01}):    # 1100 tokens, $0.006 each
            fake = SpendingClaude([ask("flight", DEMO_SCRIPT[0], "a"), relay_last_tool_result])
            async with system(fake=fake) as s:
                h = await s.start(orchestrator="claude", **limit)
                assert "1." in await chat(h, DEMO_SCRIPT[0])
                status = await h.query(TripWorkflow.status)
                assert status["usage"] == {"tokens": 2200, "cost_usd": 0.012}
                assert "reached its limit" in await chat(h, "the cheapest")
                assert len(fake.calls) == 2                              # no third call
                calls = [e for e in s.hub.history(h.id) if e["type"] == "llm_call"]
                assert [c["cost_usd"] for c in calls] == [0.006, 0.006]
    asyncio.run(scenario())


def test_time_limit_ends_the_trip_and_rolls_back():
    async def scenario():
        async with system() as s:
            h = await s.start(max_trip_seconds=4)
            await chat(h, *DEMO_SCRIPT[:3])         # flight booked, hotel missing
            result = await h.result()
            assert result.outcome == "expired" and "flight" in result.canceled
            assert "time limit" in result.notes[-1]
    asyncio.run(scenario())


def test_history_survives_a_web_restart_and_only_approvers_decide(database_url):
    settings = Settings(approval_over_usd=700, approvers=f"kim:{CODE}:", events_token="e" * 20)

    async def scenario():
        async with system(settings) as s:
            def web():                              # a new web server process: empty memory
                app = create_app(s.client, EventHub(), task_queue=QUEUE, settings=settings,
                                 accept_external_events=True)
                return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t",
                                         timeout=30)
            async with web() as c:
                trip = (await c.post("/api/trips", json={})).json()["trip_id"]
                for turn in DEMO_SCRIPT[:3]:
                    r = (await c.post(f"/api/trips/{trip}/messages", json={"text": turn})).json()
                request = r["status"]["pending_approval"]["request_id"]
            async with web() as c:
                path, body = f"/api/trips/{trip}/decision", {"request_id": request, "approved": True}
                for headers in ({}, {"Authorization": f"Bearer {'x' * 20}"}):
                    assert (await c.post(path, json=body, headers=headers)).status_code == 401
                good = {"Authorization": f"Bearer {CODE}"}
                r = await c.post(path, json=body, headers=good)
                assert r.status_code == 200 and "Booked!" in r.json()["reply"]
                assert (await c.post(path, json=body, headers=good)).status_code == 409
                assert (await c.post(f"/internal/events/{trip}", json={"type": "x"})).status_code == 401
            async with web() as c:
                events = (await c.get(f"/api/trips/{trip}/transcript")).json()["events"]
            assert [e["text"] for e in events if e["type"] == "user"] == DEMO_SCRIPT[:3]
            assert [e["by"] for e in events if e["type"] == "decision"] == ["kim"]
            assert {"a2a_request", "a2a_response", "reply"} <= {e["type"] for e in events}
            assert len({e["id"] for e in events}) == len(events)
    asyncio.run(scenario())


def test_event_log_is_append_only_and_never_blocks_a_trip(database_url):
    import psycopg
    log = EventLog(database_url)
    assert log.append("t", {"type": "user", "text": "hi"})
    with psycopg.connect(database_url, autocommit=True) as conn:
        for sql in ("UPDATE trip_events SET type = 'x'", "DELETE FROM trip_events"):
            with pytest.raises(psycopg.errors.RaiseException, match="append-only"):
                conn.execute(sql)
    assert log.history("t") == [{"type": "user", "text": "hi"}]
    down = EventLog("postgresql://nobody@127.0.0.1:9/none")
    assert down.append("t", {"type": "user"}) is False
    assert down.append("t", {"type": "user"}) is False      # paused: returns at once
