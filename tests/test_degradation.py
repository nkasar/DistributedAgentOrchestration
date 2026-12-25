"""What the traveller gets while a part is down (Phase 8). The eval cases ``outage_*`` cover the
conversations; these tests cover what they can't: restarts, new runs and real connections."""
import asyncio
import os
import socket
import uuid
from datetime import timedelta

import pytest

pytest.importorskip("temporalio")
httpx = pytest.importorskip("httpx")

from temporalio.client import Client  # noqa: E402
from temporalio.testing import WorkflowEnvironment  # noqa: E402
from temporalio.worker import Replayer  # noqa: E402

from test_sagas import BOTH, FLIGHT, NAME, always, run_together  # noqa: E402
from travel_a2a.agents.trip_logic import outage_choice  # noqa: E402
from travel_a2a.config import Settings  # noqa: E402
from travel_a2a.events import EventHub  # noqa: E402
from travel_a2a.temporal import TripWorkflow  # noqa: E402


@pytest.mark.parametrize("text, choice", [
    ("1", "wait"), ("Option 2", "flight"), ("3.", "cancel"), ("I'll wait", "wait"),
    ("try again", "wait"), ("keep the flight and wait", "wait"), ("just keep the flight", "flight"),
    ("no hotel", "flight"), ("cancel the hotel, only the flight", "flight"),
    ("Cancel everything", "cancel"), ("yes, cancel the trip", "cancel"),
    # not clear enough to act on
    ("keep the flight", None), ("don't cancel", None), ("don\u2019t cancel it", None),
    ("I can't wait, cancel everything", None), ("cancel the hotel", None), ("4 nights", None),
    ("how long should I wait?", None), ("wait, or cancel", None), ("never cancel", None)])
def test_only_a_clear_answer_counts(text, choice):
    assert outage_choice(text) == choice


async def until(probe, seconds=30):
    for _ in range(seconds * 10):
        if await probe():
            return
        await asyncio.sleep(0.1)
    raise AssertionError("timed out")


async def waiting(t):
    """A trip with a booked flight whose traveller waits for the hotel agent."""
    await t.chat(BOTH, "cheapest")
    t.hotel.fault = always("down")
    assert "What would you like?" in await t.chat(NAME)
    assert "I'm keeping flight" in await t.chat("wait")


async def waiting_survives_new_runs_and_replays(w):
    t = await w.new_trip(hold_seconds=600, max_turns_per_run=1)
    await waiting(t)
    await t.chat("hello")               # every message moves the trip to another run
    status = await t.status()
    assert status["runs_continued"] and status["hold"]["waiting"] and status["outcome"] == "open"
    t.hotel.heal()
    await until(lambda: _free(t))
    history = await t.handle.fetch_history()
    await t.chat("4 nights", "option 1")
    result = await t.result()
    assert result.outcome == "completed" and set(result.bookings) == {"flight", "hotel"}
    assert len(t.flight.booked()) == 1 and len(t.hotel.booked()) == 1
    for h in (history, await t.handle.fetch_history()):
        await Replayer(workflows=[TripWorkflow]).replay_workflow(h)


async def _free(t):
    return (await t.status())["hold"] is None


async def time_to_wait_runs_out(w):
    t = await w.new_trip(hold_seconds=5)
    await waiting(t)
    await asyncio.sleep(1)
    t.hotel.fault = lambda text, data: None if text == "ping" else "down"   # it only looks alive
    await until(lambda: _over(t))
    t.hotel.heal()                      # the rollback checks that no hotel is left
    result = await t.result()
    assert result.outcome == "expired" and not t.flight.booked() and not t.hotel.booked()
    assert "could not be booked in time" in str(result.notes)


async def _over(t):
    return (await t.status())["outcome"] != "open"


async def mind_changed_while_waiting(w):
    t = await w.new_trip(hold_seconds=600)
    await waiting(t)
    assert "still trying" in await t.chat("any news")
    assert "you keep the flight" in await t.chat("only the flight")
    t.hotel.heal()
    result = await t.result()
    assert result.outcome == "completed" and list(result.bookings) == ["flight"]
    assert not t.hotel.booked()


async def whole_trip_canceled_while_waiting(w):
    t = await w.new_trip(hold_seconds=600)
    await waiting(t)
    await t.handle.execute_update(TripWorkflow.cancel_trip)
    t.hotel.heal()
    assert (await t.result()).outcome == "canceled" and not t.flight.booked()


async def details_are_added_to_a_kept_request(w):
    """The first request never arrived; what follows belongs to it. That holds both when it is
    unknown whether it arrived, and when the circuit breaker didn't let it out."""
    for refused in (False, True):
        t = await w.new_trip(call_attempts=1)
        if refused:
            for _ in range(3):
                t.breakers["flight"].failed(False)
        else:
            t.flight.fault = always("down")
        reply = await t.chat("Fly from New York to Paris on 2031-12-15")
        assert ("kept your request" if refused else "can't tell") in reply
        t.flight.heal()
        await until(lambda: _closed(t.breakers["flight"]))
        assert "($464.00 total)" in await t.chat("for 2 people")


async def _closed(breaker):
    return breaker.state != "open"


def test_waiting_for_the_hotel():
    run_together(waiting_survives_new_runs_and_replays, time_to_wait_runs_out,
                 mind_changed_while_waiting, whole_trip_canceled_while_waiting,
                 details_are_added_to_a_kept_request)


# ----------------------------------------------------------------------- web
def _free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def test_page_starts_without_temporal_and_goes_on_when_it_is_there(monkeypatch):
    """The same server object: first Temporal is missing, then it starts at that address."""
    from travel_a2a.temporal.worker import build_remotes, make_worker
    from travel_a2a.web import app as web_app, health
    from travel_a2a.web.app import create_app
    monkeypatch.setattr(health, "KEEP", 0)
    monkeypatch.setattr(web_app, "QUERY_SECONDS", 2)
    settings = Settings(database_url="", rag_enabled=False, approval_over_usd=0)
    port, queue = _free_port(), f"web-{uuid.uuid4().hex[:6]}"

    async def scenario():
        client = await Client.connect(f"127.0.0.1:{port}", lazy=True)
        hub = EventHub()
        app = create_app(client, hub, task_queue=queue, settings=settings)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t",
                                     timeout=30) as page:
            assert (await page.get("/")).status_code == 200
            assert (await page.get("/api/health")).json()["down"] == ["temporal"]
            assert (await page.post("/api/trips")).status_code == 503
            async with await WorkflowEnvironment.start_local(
                    port=port, dev_server_existing_path=os.environ.get("TEMPORAL_DEV_SERVER_PATH"),
                    dev_server_log_level="error") as env:
                assert (await page.get("/api/health")).json()["ok"]
                trip = (await page.post("/api/trips")).json()["trip_id"]
                # no worker answers: that is an outage, not an unknown trip
                assert (await page.get(f"/api/trips/{trip}")).status_code == 503
                async with make_worker(env.client, build_remotes(settings), queue, settings=settings):
                    r = await page.post(f"/api/trips/{trip}/messages", json={"text": FLIGHT})
                    assert "flight options" in r.json()["reply"]
                    assert (await page.get("/api/trips/web-unknown")).status_code == 404
                    dead = Settings(database_url=f"postgresql://x:x@127.0.0.1:{_free_port()}/x")
                    other = create_app(client, EventHub(), task_queue=queue, settings=dead)
                    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=other),
                                                 base_url="http://t", timeout=30) as without_db:
                        r = await without_db.post(f"/api/trips/{trip}/messages", json={"text": "1"})
                        assert r.status_code == 503 and "database" in r.json()["detail"]
                        assert (await without_db.get(f"/api/trips/{trip}")).json()["turns"] == 1
            # gone again, in the middle of the trip: not "unknown", or the page would drop it
            assert (await page.get(f"/api/trips/{trip}")).status_code == 503
            r = await page.post(f"/api/trips/{trip}/messages", json={"text": "cheapest"})
            assert r.status_code == 503 and "Your trip is saved" in r.json()["detail"]
            assert [e["text"] for e in hub.history(trip) if e["type"] == "user"] == [FLIGHT]
    asyncio.run(asyncio.wait_for(scenario(), 80))


def test_health_reports_a_missing_database():
    from travel_a2a.web.health import Health

    class Works:
        class service_client:
            @staticmethod
            async def check_health(timeout: timedelta):
                return True

    async def scenario():
        dead = f"postgresql://x:x@127.0.0.1:{_free_port()}/x"
        report = await Health(Works, dead).report()
        assert report["down"] == ["database"] and "nothing new can be booked" in report["message"]
        assert (await Health(Works).report()) == {"ok": True, "down": [], "message": ""}
    asyncio.run(scenario())
