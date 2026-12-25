"""A slow or dead agent costs little, and only those who need it (Phase 7)."""
import asyncio
import logging
import os
import threading
import time
import uuid
from contextlib import asynccontextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from types import SimpleNamespace as NS

import pytest

pytest.importorskip("temporalio")

from temporalio.testing import WorkflowEnvironment  # noqa: E402

from travel_a2a.a2a import A2AClient, A2AError, A2AServer, HttpTransport  # noqa: E402
from travel_a2a.a2a.client import deadline  # noqa: E402
from travel_a2a.a2a.http import serve_in_background  # noqa: E402
from travel_a2a.a2a.server import BUSY  # noqa: E402
from travel_a2a.agents import build_flight_agent, build_hotel_agent  # noqa: E402
from travel_a2a.breaker import CircuitOpen  # noqa: E402
from travel_a2a.config import Settings  # noqa: E402
from travel_a2a.temporal import TripParams, TripWorkflow  # noqa: E402
from travel_a2a.temporal.activities import LANE_SIZE  # noqa: E402
from travel_a2a.temporal.worker import make_worker  # noqa: E402

from test_sagas import BOTH, FLIGHT, NAME, Faulty, always  # noqa: E402


@asynccontextmanager
async def service(env, *, breaker_seconds=10, remotes=None, **params):
    """One worker for many trips. ``calls`` lists what reached the hotel agent's connection."""
    settings = Settings(database_url="", rag_enabled=False, approval_over_usd=0,
                        breaker_seconds=breaker_seconds)
    flight, hotel = Faulty(build_flight_agent(settings)), Faulty(build_hotel_agent(settings))
    queue = f"q-{uuid.uuid4().hex[:8]}"
    worker = make_worker(env.client, {"flight": flight, "hotel": hotel, **(remotes or {})}, queue,
                         settings=settings)

    async def new_trip():
        trip = await env.client.start_workflow(TripWorkflow.run, TripParams(**{"hold_seconds": 0, **params}),
                                               id=f"t-{uuid.uuid4().hex}", task_queue=queue)

        async def chat(*texts):
            for text in texts:
                began = time.perf_counter()
                reply = await trip.execute_update(TripWorkflow.chat, text)
            return reply, time.perf_counter() - began       # of the last message
        return NS(chat=chat, result=lambda: asyncio.wait_for(trip.result(), 40),
                  status=lambda: trip.query(TripWorkflow.status))
    async with worker:
        yield NS(flight=flight, hotel=hotel, new_trip=new_trip,
                 breakers=worker.activities.breakers)


async def second_trip_hears_at_once(env):
    async with service(env, breaker_seconds=4) as s:
        calls = []
        s.hotel.fault = lambda text, data: (text != "ping" and calls.append(text)) or "down"
        first, second = await s.new_trip(), await s.new_trip()
        await asyncio.gather(first.chat(BOTH, "cheapest"), second.chat(BOTH, "cheapest"))
        reply, waited = await first.chat(NAME)
        assert "rolling back" in reply and waited < 12
        made = len(calls)
        await asyncio.sleep(4.5)    # the pause is over, but nobody has to try the dead agent
        reply, waited = await second.chat(NAME)
        assert "rolled back" in reply and waited < 2
        assert len(calls) == made
        assert (await second.result()).outcome == "compensated"

        s.hotel.heal()                                  # and it notices when the agent is back
        assert (await first.result()).outcome == "compensated"
        assert s.breakers["hotel"].state == "closed"
        reply, _ = await (await s.new_trip()).chat(BOTH, "cheapest", NAME)
        assert "How many nights" in reply
        assert len(s.flight.booked()) == 1 and not s.hotel.booked()


async def flight_trips_do_not_wait_for_a_hanging_hotel(env):
    async with service(env, call_timeout_seconds=6, call_attempts=1) as s:
        hung = []

        def hang(text, data):
            hung.append(text)
            time.sleep(5)
            return "down"
        many = LANE_SIZE + 6                            # more than its lane has room for
        trips = await asyncio.gather(*(s.new_trip() for _ in range(many)))
        await asyncio.gather(*(t.chat(BOTH, "cheapest") for t in trips))
        s.hotel.fault = hang
        waiting = [asyncio.create_task(t.chat(NAME)) for t in trips]
        while len(hung) < LANE_SIZE:
            await asyncio.sleep(0.05)
        for _ in range(3):
            t = await s.new_trip()
            for text in (FLIGHT, "cheapest", NAME):
                assert (await t.chat(text))[1] < 1
            assert "flight" in (await t.status())["bookings"]
        assert not any(w.done() for w in waiting)       # they really were waiting all the time
        await asyncio.gather(*waiting)


async def busy_agent_is_asked_again(env):
    """"Busy" is an answer: it neither opens the breaker nor ends the trip."""
    async with service(env) as s:
        seen = []
        send = s.flight.send_message

        def busy_at_first(*a, **kw):
            seen.append(a)
            if len(seen) <= 4:
                raise A2AError(BUSY, "too many calls")
            return send(*a, **kw)
        s.flight.send_message = busy_at_first
        reply, _ = await (await s.new_trip()).chat(FLIGHT)
        assert "flight options" in reply and len(seen) == 5
        assert s.breakers["flight"].state == "closed"


async def hanging_connection_is_given_up_in_time(env):
    """The HTTP call ends before the step does, so no thread is left behind."""
    silent = ThreadingHTTPServer(("127.0.0.1", 0), type("Silent", (BaseHTTPRequestHandler,), {
        "do_POST": lambda self: time.sleep(12), "log_message": lambda *a: None}))
    silent.daemon_threads = True
    threading.Thread(target=silent.serve_forever, daemon=True).start()
    try:
        hotel = _client_for(f"http://127.0.0.1:{silent.server_port}/")
        send, took = hotel.send_message, []

        def timed(*a, **kw):
            began = time.monotonic()
            try:
                return send(*a, **kw)
            finally:
                took.append(time.monotonic() - began)
        hotel.send_message = timed
        async with service(env, remotes={"hotel": hotel}, call_timeout_seconds=2,
                           call_attempts=1) as s:
            t = await s.new_trip()
            reply, waited = await t.chat(BOTH, "cheapest", NAME)
            assert "rolling back" in reply and waited < 20     # 2 s for the call, 15 to undo
            assert took and max(took) < 2       # the thread is free again before the step ends
            assert s.breakers["hotel"]._failed >= 1 or s.breakers["hotel"].state != "closed"
    finally:
        silent.shutdown()
        silent.server_close()


def _client_for(url):
    """A client that has read a real card, and whose calls go to ``url``."""
    httpd = serve_in_background(A2AServer(build_hotel_agent(Settings(database_url=""))))
    try:
        client = A2AClient(HttpTransport(f"http://127.0.0.1:{httpd.server_port}/"))
        assert client.card
    finally:
        httpd.shutdown()
        httpd.server_close()
    client.transport.rpc_url = url
    return client


def test_outages():
    scenarios = [second_trip_hears_at_once, busy_agent_is_asked_again,
                 hanging_connection_is_given_up_in_time]

    async def main():
        logging.getLogger("temporalio").setLevel(logging.ERROR)
        async with await WorkflowEnvironment.start_local(
                dev_server_existing_path=os.environ.get("TEMPORAL_DEV_SERVER_PATH"),
                dev_server_log_level="error") as env:
            results = await asyncio.gather(*(s(env) for s in scenarios), return_exceptions=True)
            for s, r in zip(scenarios, results):
                if isinstance(r, BaseException):
                    raise AssertionError(f"{s.__name__}: {r!r}") from r
            await flight_trips_do_not_wait_for_a_hanging_hotel(env)     # alone: it measures time
    asyncio.run(asyncio.wait_for(main(), 100))


# ------------------------------------------------------------------- the agents
def test_agent_takes_a_limited_number_of_calls():
    agent = build_flight_agent(Settings(database_url=""))
    httpd = serve_in_background(A2AServer(agent), max_calls=1)
    begun, go_on = threading.Event(), threading.Event()
    process = agent.process

    def slow(*a):
        begun.set()
        go_on.wait(10)
        return process(*a)
    agent.process = slow
    try:
        client = A2AClient(HttpTransport(agent.card.url))
        first = threading.Thread(target=client.send_message, args=(FLIGHT,))
        first.start()
        assert begun.wait(5)
        with pytest.raises(A2AError, match="too many calls") as e:
            client.send_message(FLIGHT)
        assert e.value.code == BUSY
        go_on.set()
        first.join(10)
        assert "flight options" in client.send_message(FLIGHT).reply_text      # its place is free
    finally:
        go_on.set()
        httpd.shutdown()
        httpd.server_close()


def test_no_call_without_time_left():
    token = deadline.set(time.monotonic() - 1)
    try:
        with pytest.raises(A2AError, match="no time left"):
            HttpTransport("http://127.0.0.1:9/").rpc({"method": "GetTask"})
    finally:
        deadline.reset(token)


def test_busy_conversation_is_not_an_outage(monkeypatch):
    from travel_a2a.a2a import InProcessTransport
    from travel_a2a.storage import memory
    monkeypatch.setattr(memory, "LOCK_TIMEOUT", 0.1)
    agent = build_flight_agent(Settings(database_url=""))
    client = A2AClient(InProcessTransport(A2AServer(agent)))
    task = client.send_message(FLIGHT)
    held, done = threading.Event(), threading.Event()

    def hold():
        with agent.storage.turn(task.context_id):
            held.set()
            done.wait(5)
    t = threading.Thread(target=hold)
    t.start()
    held.wait(5)
    try:
        with pytest.raises(A2AError) as e:
            client.send_message("1", task_id=task.id)
        assert e.value.code == BUSY
    finally:
        done.set()
        t.join()


def test_database_connections_are_limited(database_url, monkeypatch):
    from travel_a2a.storage import StorageError, postgres
    monkeypatch.setattr(postgres, "MAX_CONNECTIONS", 1)
    monkeypatch.setattr(postgres, "CONNECTION_WAIT", 0.1)
    db = postgres.Database(database_url, "SELECT 1")
    with db.connect():
        with pytest.raises(StorageError, match="too many database connections"):
            with db.connect():
                pass
    with db.connect() as conn:
        assert conn.execute("SELECT 1").fetchone()


# ------------------------------------------------------------------- Claude
def test_claude_has_a_breaker_that_ignores_our_own_mistakes():
    from travel_a2a.brains.claude_brain import _guarded
    client, settings = type("Client", (), {})(), Settings(breaker_failures=2)

    def fail(status):
        with pytest.raises(RuntimeError):
            with _guarded(client, settings):
                e = RuntimeError("no")
                e.status_code = status
                raise e
    for _ in range(4):
        fail(400)
    fail(529)
    fail(None)
    with pytest.raises(CircuitOpen):
        with _guarded(client, settings):
            pass


def test_pauses_are_random_but_bounded(monkeypatch):
    from datetime import timedelta

    from temporalio.common import RetryPolicy
    from travel_a2a.temporal import activities
    info = NS(attempt=3, retry_policy=RetryPolicy(initial_interval=timedelta(seconds=1),
                                                  maximum_interval=timedelta(seconds=30)))
    monkeypatch.setattr(activities.activity, "info", lambda: info)
    pauses = [activities._pause().total_seconds() for _ in range(50)]
    assert 2 <= min(pauses) and max(pauses) <= 4 and len(set(pauses)) > 10
    info.attempt = 5000
    assert activities._pause().total_seconds() <= 30
    assert 60 <= activities._pause(60).total_seconds() <= 61
