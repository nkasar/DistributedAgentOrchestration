"""Phase 9: clean stops, readiness, several copies of a service, and one login per service.
The real containers are tested in tests/failover."""
import asyncio
import json
import os
import signal
import socket
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
import uuid
from contextlib import contextmanager
from pathlib import Path

import pytest
from temporalio import workflow

from travel_a2a import copies as copies_module
from travel_a2a.a2a import A2AClient, A2AServer, HttpTransport
from travel_a2a.a2a.client import A2AError
from travel_a2a.a2a.http import make_http_server
from travel_a2a.a2a.server import BUSY
from travel_a2a.agents import build_flight_agent
from travel_a2a.config import Settings
from travel_a2a.eventlog import EventLog, LoggingSink, follow
from travel_a2a.events import EventHub, HttpEventSink, new_event

ROOT = Path(__file__).resolve().parent.parent
FLIGHT = "Fly from Paris to Rome on 2031-06-10 for 1 person"


# ------------------------------------------------------------------ helpers
@contextmanager
def agent(host="127.0.0.1", port=0, slow=None, works=None):
    """A Flight Agent behind HTTP. ``slow`` is an event that each message waits for."""
    server = A2AServer(build_flight_agent(Settings(database_url="")))
    if works:
        server.storage.works = works
    server.seen = []
    process = server.agent.process

    def recorded(task, message, turn):
        server.seen.append(message.text)
        if slow:
            slow.wait(10)
        process(task, message, turn)
    server.agent.process = recorded
    httpd = make_http_server(server, host, port)
    # like in a container: the card has no usable address, so calls go to the service's name
    server.card.url = f"http://0.0.0.0:{httpd.server_address[1]}/"
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    httpd.seen, httpd.port = server.seen, httpd.server_address[1]
    try:
        yield httpd
    finally:
        if not httpd.stopping:
            httpd.shutdown()
            httpd.server_close()


def get(port, path, host="127.0.0.1"):
    try:
        with urllib.request.urlopen(f"http://{host}:{port}{path}", timeout=5) as r:
            return r.status, json.load(r)
    except urllib.error.HTTPError as e:
        return e.code, json.load(e)


def wait_for(probe, timeout=8):
    until = time.monotonic() + timeout
    while time.monotonic() < until:
        if found := probe():
            return found
        time.sleep(0.02)
    raise AssertionError("timed out")


@pytest.fixture
def service(monkeypatch):
    """Lets the name "flight" answer with the given addresses, in this order."""
    def answer(*addresses):
        real = socket.getaddrinfo

        def lookup(host, port, *args, **kwargs):
            if host != "flight":
                return real(host, port, *args, **kwargs)
            return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", (a, port)) for a in addresses]
        monkeypatch.setattr(socket, "getaddrinfo", lookup)
        monkeypatch.setattr(copies_module.random, "shuffle", lambda found: None)
    return answer


# ------------------------------------------------------- clean stop, readiness
def test_a_stopping_agent_finishes_its_call_and_takes_no_new_one():
    go = threading.Event()
    with agent(slow=go) as httpd:
        answers = []
        client = A2AClient(HttpTransport(f"http://127.0.0.1:{httpd.port}"))
        call = threading.Thread(target=lambda: answers.append(client.send_message(FLIGHT)))
        call.start()
        wait_for(lambda: httpd.seen)
        done = []
        stop = threading.Thread(target=lambda: done.append(httpd.finish(8)))
        stop.start()

        def refused():
            try:
                socket.create_connection(("127.0.0.1", httpd.port), 1).close()
            except OSError:
                return True
        wait_for(refused)
        assert not done and not answers
        go.set()
        call.join(5), stop.join(5)
        assert done == [True] and "SkyHigh" in answers[0].reply_text


def test_a_stop_does_not_wait_for_ever():
    go = threading.Event()
    with agent(slow=go) as httpd:
        client = A2AClient(HttpTransport(f"http://127.0.0.1:{httpd.port}"))
        call = threading.Thread(target=client.send_message, args=(FLIGHT,))
        call.start()
        wait_for(lambda: httpd.seen)
        assert httpd.finish(0.2) is False
        go.set()
        call.join(5)


def test_alive_and_ready_are_different_questions():
    works = [True]
    with agent(works=lambda: works[0]) as httpd:
        assert get(httpd.port, "/readyz") == (200, {"ready": True})
        works[0] = False
        httpd._asked = float("-inf")        # the last answer is reused for two seconds
        assert get(httpd.port, "/healthz")[0] == 200
        assert get(httpd.port, "/readyz") == (503, {"ready": False})
        with pytest.raises(A2AError) as e:
            A2AClient(HttpTransport(f"http://127.0.0.1:{httpd.port}")).send_message(FLIGHT)
        assert e.value.code == BUSY and httpd.seen == []    # refused before any work


@pytest.mark.skipif(sys.platform == "win32", reason="Windows can't send SIGTERM; the container tests do")
def test_sigterm_ends_an_agent_cleanly():
    process = subprocess.Popen([sys.executable, "main.py", "serve", "flight", "--port", "0"], cwd=ROOT,
                               stdout=subprocess.PIPE, text=True, env={**os.environ, "PYTHONUNBUFFERED": "1"})
    process.stdout.readline()
    process.send_signal(signal.SIGTERM)
    assert process.wait(10) == 0


# ------------------------------------------------------------ several copies
def test_a_call_moves_on_only_if_nothing_was_done(service):
    with agent("127.0.0.2") as second:
        # nobody listens on the first address
        service("127.0.0.1", "127.0.0.2")
        client = A2AClient(HttpTransport(f"http://flight:{second.port}"))
        assert "SkyHigh" in client.send_message(FLIGHT).reply_text
        # the first one can't work
        with agent("127.0.0.1", second.port, works=lambda: False) as first:
            assert "SkyHigh" in client.send_message(FLIGHT).reply_text
            assert first.seen == [] and len(second.seen) == 2


def test_a_broken_call_is_not_repeated_by_the_client(service):
    """The copy took the message and died. Whether it booked something is unknown, so this is
    for the caller to find out (docs/SAGAS.md), not a case for the next copy."""
    listener = socket.create_server(("127.0.0.1", 0))
    port = listener.getsockname()[1]

    def hang_up():
        for _ in range(1):
            connection, _peer = listener.accept()
            connection.recv(65536)
            connection.close()
    threading.Thread(target=hang_up, daemon=True).start()
    with agent("127.0.0.2", port) as second:
        service("127.0.0.1", "127.0.0.2")
        transport = HttpTransport(f"http://flight:{port}")
        with pytest.raises(A2AError):
            transport.rpc({"jsonrpc": "2.0", "id": 1, "method": "SendMessage", "params": {}})
        assert second.seen == []
    listener.close()


def test_the_token_goes_to_every_copy_but_not_elsewhere(service):
    service("127.0.0.1", "127.0.0.2")
    assert copies_module.copies("http://flight:8001/x") == [
        ("http://127.0.0.1:8001/x", "flight:8001"), ("http://127.0.0.2:8001/x", "flight:8001")]
    for url in ("https://flight:8001/x", "http://127.0.0.1:8001/x", "http://localhost/x"):
        assert [u for u, _ in copies_module.copies(url)] == [url]


def test_live_events_reach_every_web_copy(service):
    got = {"127.0.0.1": [], "127.0.0.2": []}
    from http.server import BaseHTTPRequestHandler, HTTPServer

    def web(host, port):
        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                got[host].append((self.path, self.headers["Host"], self.headers["Authorization"]))
                self.rfile.read(int(self.headers["Content-Length"]))
                self.send_response(200)
                self.end_headers()

            def log_message(self, *args):
                pass
        server = HTTPServer((host, port), Handler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        return server
    one = web("127.0.0.1", 0)
    two = web("127.0.0.2", one.server_address[1])
    service("127.0.0.1", "127.0.0.2")
    sink = HttpEventSink(f"http://flight:{one.server_address[1]}/events", "secret")
    sink.emit("t1", new_event("notice", text="hi"))
    wait_for(lambda: all(got.values()))
    two.shutdown(), two.server_close()
    sink.emit("t1", new_event("notice", text="again"))      # one copy is gone: the other still hears
    wait_for(lambda: len(got["127.0.0.1"]) == 2)
    assert got["127.0.0.2"] == [("/events/t1", f"flight:{one.server_address[1]}", "Bearer secret")]
    one.shutdown(), one.server_close()


# ------------------------------------------------- one event log for all copies
def test_a_page_sees_what_another_copy_wrote_once(database_url):
    async def scenario():
        log = EventLog(database_url)
        here, there = EventHub(), LoggingSink(EventHub(), EventLog(database_url))
        here.bind(asyncio.get_running_loop())
        following = asyncio.create_task(follow(log, here, every=0.1))
        shown = []

        async def page():
            async for event in here.subscribe("t1"):
                shown.append(event["text"])
        reading = asyncio.create_task(page())
        await asyncio.sleep(0.15)
        event = new_event("reply", text="from there")
        await asyncio.to_thread(there.emit, "t1", event)
        await asyncio.to_thread(there.emit, "t2", new_event("reply", text="another trip"))
        here.emit("t1", new_event("llm_delta", text="live only", transient=True))
        await asyncio.sleep(0.6)
        here.emit("t1", event)              # and once more, late, from the worker itself
        await asyncio.sleep(0.05)
        assert sorted(shown) == ["from there", "live only"]
        assert here.watched() == ["t1"]
        for task in (following, reading):
            task.cancel()
        await asyncio.gather(following, reading, return_exceptions=True)
        assert here.watched() == []
    asyncio.run(scenario())


# ---------------------------------------------------------------- web: patience
class _Temporal:
    """As much of a Temporal client as the health check needs."""

    def __init__(self):
        self.up, self.slow = True, 0
        self.service_client = self

    async def check_health(self, timeout):
        await asyncio.sleep(self.slow)
        return self.up


@pytest.fixture
def quick_checks(monkeypatch):
    from travel_a2a.web import health
    monkeypatch.setattr(health, "KEEP", 0.05)
    return health


def test_the_web_server_waits_for_the_other_copy_but_only_once(quick_checks):
    async def scenario():
        temporal = _Temporal()
        health = quick_checks.Health(temporal, takeover=1.2)
        temporal.up = False
        asyncio.get_running_loop().call_later(0.6, setattr, temporal, "up", True)
        assert await health.usable("temporal")          # taken over in time: nobody notices
        assert (await health.report())["ok"]
        temporal.up = False
        await asyncio.sleep(0.1)                        # the last answer is reused for a moment
        began = time.monotonic()
        assert (await health.report())["ok"]            # no alarm yet
        assert not await health.usable("temporal")
        assert 1 < time.monotonic() - began < 3
        began = time.monotonic()                        # the next one doesn't wait again
        assert not await health.usable("temporal") and time.monotonic() - began < 0.3
        assert (await health.report())["down"] == ["temporal"]
        temporal.slow = 3               # names of lost containers take long to look up
        await asyncio.sleep(0.1)
        began = time.monotonic()
        assert not await health.usable("temporal") and time.monotonic() - began < 1.5
        temporal.slow, temporal.up = 0, True
        await asyncio.sleep(3)
        assert await health.usable("temporal")
        temporal.up = False
        await asyncio.sleep(0.1)
        assert not await health.usable("temporal")
        with pytest.raises(quick_checks.SystemDown):
            await health.guard(lambda: asyncio.sleep(0))
    asyncio.run(scenario())


def test_a_web_copy_that_nobody_asks_knows_about_an_outage_too(quick_checks):
    async def scenario():
        temporal = _Temporal()
        health = quick_checks.Health(temporal, takeover=0.5)
        watching = asyncio.create_task(health.watch(every=0.1))
        await asyncio.sleep(0.2)
        temporal.up = False
        await asyncio.sleep(1)
        began = time.monotonic()
        assert not await health.usable("temporal") and time.monotonic() - began < 0.3
        watching.cancel()
    asyncio.run(scenario())


def test_a_call_that_breaks_during_a_takeover_is_made_again(quick_checks):
    from temporalio.service import RPCError, RPCStatusCode

    async def scenario():
        health = quick_checks.Health(_Temporal(), takeover=5)
        calls = []

        def call(*errors):
            left = list(errors)

            async def run():
                calls.append(1)
                if left:
                    raise RPCError("x", left.pop(0), b"")
                return "done"
            return run
        assert await health.guard(call(RPCStatusCode.UNAVAILABLE)) == "done" and len(calls) == 2
        with pytest.raises(quick_checks.SystemDown):        # e.g. an approval: only once
            await health.guard(call(RPCStatusCode.UNAVAILABLE), again=False)
        assert len(calls) == 3
        with pytest.raises(RPCError):                       # an answer, not an outage
            await health.guard(call(RPCStatusCode.NOT_FOUND))
        assert len(calls) == 4
    asyncio.run(scenario())


# --------------------------------------------------------------- database logins
@pytest.fixture
def logins(database_url):
    """Runs the set-up twice in a database of its own; its logins get a prefix."""
    psycopg = pytest.importorskip("psycopg")
    from travel_a2a.storage import setup
    base, prefix = os.environ["A2A_TEST_DATABASE_URL"], f"t{uuid.uuid4().hex[:8]}_"
    server, _, _ = base.rpartition("/")
    with psycopg.connect(base, autocommit=True) as admin:
        admin.execute(f'CREATE DATABASE "{prefix}db"')
        try:
            for secret in ("old", "new"):
                setup.set_up(f"{server}/{prefix}db", {n: secret for n in setup.LOGINS}, prefix)
            address = server.split("@")[1]
            yield lambda login, secret="new", db="db": \
                f"postgresql://{prefix}{login}:{secret}@{address}/{prefix}{db}"
        finally:
            for db in ("db", "temporal", "temporal_visibility"):
                admin.execute(f'DROP DATABASE IF EXISTS "{prefix}{db}" WITH (FORCE)')
            for login in setup.LOGINS:
                admin.execute(f'DROP ROLE IF EXISTS "{prefix}{login}"')


def test_an_agent_can_touch_only_its_own_data(logins):
    import psycopg
    from travel_a2a.breaker import BreakerBoard
    from travel_a2a.storage.postgres import PostgresStorage, confirmed_bookings
    flight, hotel = (PostgresStorage(logins(a), a) for a in ("flight", "hotel"))
    code = flight.bookings.create("FL", {"passenger_name": "Ada"}, "k1", "trip-1")["confirmation"]
    hotel.bookings.create("HT", {}, "k1", "trip-1")
    assert flight.works() and hotel.bookings.get(code) is None

    prefix = logins("flight").split("//")[1].split("flight")[0]
    with psycopg.connect(logins("hotel"), autocommit=True) as conn:
        for statement in ("SELECT * FROM {}flight.bookings", "DELETE FROM {}flight.bookings",
                          "SELECT * FROM {}trips.bookings", "CREATE TABLE public.x (n int)"):
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                conn.execute(statement.format(prefix))

    # the workers: enough for the bookings check, but no names, and no changes
    assert sorted(row[0] for row in confirmed_bookings(logins("trips"), 0, 60)) == ["flight", "hotel"]
    with psycopg.connect(logins("trips"), autocommit=True) as conn:
        assert "Ada" not in str(conn.execute("SELECT * FROM bookings").fetchall())
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            conn.execute(f"SELECT * FROM {prefix}flight.bookings")
        with pytest.raises(psycopg.Error):
            conn.execute("DELETE FROM bookings")
    log = EventLog(logins("trips"))
    assert log.append("t1", new_event("notice", text="hi")) and len(log.history("t1")) == 1
    assert BreakerBoard(logins("trips")).read() == {}


def test_logins_reach_only_their_database_and_passwords_can_change(logins):
    import psycopg
    with psycopg.connect(logins("temporal", db="temporal"), autocommit=True) as conn:
        conn.execute("CREATE TABLE ok (n int)")
    for url in (logins("temporal"), logins("flight", db="temporal"), logins("flight", secret="old")):
        with pytest.raises(psycopg.OperationalError):
            psycopg.connect(url, connect_timeout=5)


# --------------------------------------------------------------------- upgrades
@workflow.defn(name="TripWorkflow", sandboxed=False)
class Incompatible:
    @workflow.run
    async def run(self, _params: dict) -> None:
        await workflow.sleep(5)


def test_the_upgrade_check_finds_trips_that_would_get_stuck(monkeypatch):
    from temporalio.testing import WorkflowEnvironment
    from travel_a2a.temporal import upgrade
    from travel_a2a.temporal.cli import say, start_trip
    from travel_a2a.temporal.worker import build_remotes, make_worker

    async def scenario():
        async with await WorkflowEnvironment.start_local() as env:
            settings = Settings(database_url="")
            async with make_worker(env.client, build_remotes(settings), "q", settings=settings):
                trip = await start_trip(env.client, "t1", 600, task_queue="q", settings=settings)
                await say(trip, FLIGHT, uuid.uuid4().hex)

                async def replay():
                    for _ in range(50):         # the list of trips lags behind a little
                        report = await upgrade.replay_trips(env.client)
                        if report.checked:
                            return report
                        await asyncio.sleep(0.2)
                assert (await replay()).broken == {}
                monkeypatch.setattr(upgrade, "TripWorkflow", Incompatible)
                assert list((await replay()).broken) == ["t1"]
    asyncio.run(scenario())


def test_a_message_that_temporal_has_forgotten_is_sent_again():
    """After a restart, a Temporal server may not know a message that it had accepted."""
    from temporalio.service import RPCError, RPCStatusCode
    from travel_a2a.temporal.cli import say

    class Trip:
        def __init__(self, forgets):
            self.forgets, self.ids = forgets, []

        async def execute_update(self, _update, _text, id):
            self.ids.append(id)
            if len(self.ids) <= self.forgets:
                raise RPCError("update not found", RPCStatusCode.NOT_FOUND, b"")
            return "hello"

        def get_update_handle_for(self, _update, _id):
            return self

        async def result(self):
            raise RPCError("update not found", RPCStatusCode.NOT_FOUND, b"")

    trip = Trip(forgets=1)
    assert asyncio.run(say(trip, "hi", "m1")) == "hello" and trip.ids == ["m1", "m1"]
    with pytest.raises(RPCError):       # a trip that is really over still says so, and soon
        asyncio.run(say(Trip(forgets=99), "hi", "m1"))
