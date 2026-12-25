"""Two regions: the supplier, the region number, and bookings that one database has lost.

The supplier is the made-up one, in this process. Two agents with their own tables stand for the
two regions: "b" has a copy of the database that misses the last seconds of "a"."""
import asyncio
import json
import os
import socket
import threading
import time
import uuid

import pytest

psycopg = pytest.importorskip("psycopg")
from travel_a2a.region import SCHEMA, Region, RegionReplaced  # noqa: E402
from travel_a2a.storage.base import StorageError  # noqa: E402
from travel_a2a.storage.postgres import Database, PostgresStorage, conflicting_bookings, keep_booking  # noqa: E402
from travel_a2a.storage.supplied import SuppliedBookings  # noqa: E402
from travel_a2a.supplier import NotInCharge, Supplier, SupplierDown  # noqa: E402

KEYS = {"a": "key-a", "b": "key-b"}
OFFER = {"flight_id": "SK1", "total_price": 100.0, "passenger_name": "Ada"}


@pytest.fixture
def supplier(tmp_path):
    uvicorn = pytest.importorskip("uvicorn")
    from travel_a2a.supplier_app import create_supplier
    app = create_supplier(str(tmp_path / "s.db"), KEYS, "admin")
    sock = socket.create_server(("127.0.0.1", 0))
    server = uvicorn.Server(uvicorn.Config(app, log_level="error"))
    thread = threading.Thread(target=server.run, kwargs={"sockets": [sock]}, daemon=True)
    thread.start()
    url = f"http://127.0.0.1:{sock.getsockname()[1]}"
    yield url
    server.should_exit = True
    thread.join(10)


def put_in_charge(url, region, number, password="admin"):
    import urllib.error
    import urllib.request
    request = urllib.request.Request(f"{url}/account", json.dumps({"region": region, "number": number}).encode(),
                                     {"Authorization": f"Bearer {password}", "Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(request, timeout=5) as r:
            return r.status
    except urllib.error.HTTPError as e:
        return e.code


def client(url, region, key=None):
    return Supplier(url, region, key or KEYS[region])


# ------------------------------------------------------------------ the supplier
def test_the_supplier_books_once_per_key_and_only_for_the_region_in_charge(supplier):
    a, b = client(supplier, "a"), client(supplier, "b")
    with pytest.raises(NotInCharge):        # nobody is in charge yet
        a.book("k/1:book", "flight", "FL", OFFER, "t1", 1)
    assert put_in_charge(supplier, "a", 1) == 200
    first = a.book("k/1:book", "flight", "FL", OFFER, "t1", 1)
    assert a.book("k/1:book", "flight", "FL", OFFER, "t1", 1) == first == a.by_key("k/1:book")
    assert len(a.bookings("flight", 1)) == 1 and a.bookings("hotel", 1) == [] and a.by_key("k2") is None

    assert put_in_charge(supplier, "b", 2) == 200
    for old in (lambda: a.book("k/1:book", "flight", "FL", OFFER, "t1", 1),   # even a repeated one
                lambda: a.cancel(first["code"], 1), lambda: a.cancel(first["code"], 2),
                lambda: b.cancel(first["code"], 1)):
        with pytest.raises(NotInCharge) as refused:
            old()
        assert refused.value.number == 2
    assert a.account() == {"region": "b", "number": 2}      # it may still look
    assert b.cancel(first["code"], 2)["status"] == b.cancel(first["code"], 2)["status"] == "canceled"
    assert b.cancel("FL000000", 2) is None


def test_only_the_owner_of_the_account_changes_the_region_and_the_number_only_rises(supplier):
    assert put_in_charge(supplier, "a", 5) == put_in_charge(supplier, "a", 5) == 200    # repeated
    assert put_in_charge(supplier, "b", 5) == 409           # two takeovers at once: only one works
    assert put_in_charge(supplier, "b", 4) == 409
    assert put_in_charge(supplier, "b", 6, "key-b") == 401
    assert put_in_charge(supplier, "c", 6) == 400
    for wrong in (client(supplier, "a", "key-b"), client(supplier, "c", "x")):
        with pytest.raises(SupplierDown):
            wrong.book("k", "flight", "FL", OFFER, None, 5)
    assert client(supplier, "a").bookings("", 1) == []


# ----------------------------------------------------------------- one region's side
@pytest.fixture
def regions(database_url, supplier):
    """a and b, each with its own tables. b's database is a copy, from before the bookings."""
    base, schemas, made = os.environ["A2A_TEST_DATABASE_URL"], [], {}
    for name in "ab":
        schemas.append(f"test_{uuid.uuid4().hex[:12]}")
        url = f"{base}{'&' if '?' in base else '?'}options=-csearch_path%3D{schemas[-1]}"
        table = SCHEMA.replace("CREATE SCHEMA IF NOT EXISTS region;", "").replace("region.state", "state")
        with psycopg.connect(base, autocommit=True) as conn:
            conn.execute(f"CREATE SCHEMA {schemas[-1]}")
        with psycopg.connect(url, autocommit=True) as conn:
            conn.execute(table + "INSERT INTO state (number, in_charge) VALUES (1, 'a')")
        db = OwnRegion(url, schemas[-1])
        made[name] = SuppliedBookings(db, "flight", client(supplier, name), Region(db, name))
        made[name].url = url
    put_in_charge(supplier, "a", 1)
    yield made["a"], made["b"]
    with psycopg.connect(base, autocommit=True) as conn:
        for schema in schemas:
            conn.execute(f"DROP SCHEMA {schema} CASCADE")


class OwnRegion(Database):
    """region.state is one table for the whole database; here two regions share a database."""

    def __init__(self, url, schema):
        super().__init__(url)
        self._own = schema

    def connect(self):
        outer, schema = super().connect(), self._own

        class Both:
            def __enter__(self):
                self.conn = outer.__enter__()
                return self

            def __exit__(self, *exc):
                return outer.__exit__(*exc)

            def execute(self, query, *args):
                return self.conn.execute(query.replace("region.state", f"{schema}.state")
                                         if isinstance(query, str) else query, *args)

            def __getattr__(self, name):
                return getattr(self.conn, name)
        return Both()


def take_over(supplier, b, number=2):
    put_in_charge(supplier, "b", number)
    with b._db.connect() as conn:
        conn.execute("UPDATE region.state SET number = %s, in_charge = 'b'", (number,))


def test_an_order_whose_answer_was_lost_is_found_again(regions, monkeypatch):
    a, _ = regions
    order = a._supplier.book
    monkeypatch.setattr(a._supplier, "book", lambda *x: (order(*x), 1 / 0))
    with pytest.raises(ZeroDivisionError):
        a.create("FL", OFFER, "k1", "t1")
    with a._db.connect() as conn:
        assert conn.execute("SELECT count(*) FROM bookings").fetchone()[0] == 0
    booking = a.by_key("k1")                # what the agent asks after a crash
    assert booking["status"] == "confirmed" and a.create("FL", OFFER, "k1", "t1") == booking
    assert len(a._supplier.bookings("flight", 1)) == 1 and a.by_key("other") is None


def test_the_new_region_gets_a_lost_booking_back(regions, supplier):
    a, b = regions
    lost = a.create("FL", OFFER, "task-1:book", "t1")
    take_over(supplier, b)
    assert not b.works()                    # no calls before the comparison
    assert b.compare() == [f"{lost['confirmation']} was missing here"] and b.works() and b.compare() == []
    again = b.create("FL", OFFER, "task-2:book", "t1")      # the traveller repeats the choice
    # not recovered any more, so a second, different order of this trip leaves it alone
    b.create("FL", {**OFFER, "flight_id": "SK2"}, "task-3:book", "t1")
    assert b.get(lost["confirmation"])["status"] == "confirmed" and b.compare() == []
    assert again == lost == b.create("FL", OFFER, "task-2:book", "t1") == b.by_key("task-2:book")


def test_another_choice_after_the_takeover_cancels_the_lost_booking(regions, supplier):
    a, b = regions
    lost = a.create("FL", OFFER, "task-1:book", "t1")["confirmation"]
    other = a.create("FL", OFFER, "task-9:book", "t9")["confirmation"]
    take_over(supplier, b)
    b.compare()
    new = b.create("FL", {**OFFER, "flight_id": "SK2"}, "task-2:book", "t1")["confirmation"]
    at_supplier = {x["code"]: x["status"] for x in b._supplier.bookings("flight", 1)}
    assert new != lost
    assert at_supplier == {lost: "canceled", other: "confirmed", new: "confirmed"}
    assert {c: b.get(c)["status"] for c in at_supplier} == at_supplier


def test_a_replaced_region_can_change_nothing_and_remembers_it(regions, supplier):
    a, b = regions
    code = a.create("FL", OFFER, "k1", "t1")["confirmation"]
    a.compare()
    assert a.works()
    take_over(supplier, b)
    for change in (lambda: a.create("FL", OFFER, "k2", "t2"), lambda: a.cancel(code)):
        with pytest.raises(RegionReplaced):
            change()
    with pytest.raises(StorageError):       # and now it knows without asking the supplier
        a.works()
    assert a.get(code)["status"] == "confirmed" and len(a._supplier.bookings("flight", 1)) == 1


def test_a_replaced_region_notices_without_an_order(regions, supplier):
    a, b = regions
    take_over(supplier, b)
    stop = threading.Event()
    thread = threading.Thread(target=a.follow, args=(stop,), daemon=True)
    thread.start()
    until = time.monotonic() + 10
    try:
        while time.monotonic() < until:
            try:
                a._region.number()
            except RegionReplaced:
                break
            time.sleep(0.05)
        else:
            pytest.fail("not noticed")
        assert not a.compared
    finally:
        stop.set()
        thread.join(10)


def test_a_copy_with_a_newer_database_does_not_work_for_the_old_region(regions):
    a, b = regions                          # b's database says that a is in charge
    with pytest.raises(RegionReplaced):
        b._region.number()                  # without asking the supplier
    with pytest.raises(RegionReplaced):
        b.create("FL", OFFER, "k1", "t1")
    a._region.replaced(1)                   # its own number is no news
    assert a._region.number() == 1


def test_a_cancellation_that_was_lost_shows_up_as_a_conflict(regions, supplier):
    a, b = regions
    code = a.create("FL", OFFER, "k1", "t1")["confirmation"]
    take_over(supplier, b)
    b.compare()
    b._supplier.cancel(code, 2)             # in the other region, just before it was lost
    assert b.compare() == [f"{code} is canceled at the supplier"] and b.compare() == []
    assert b.get(code)["status"] == "canceled"
    [(agent, found, trip, what)] = conflicting_bookings(b.url)
    assert (agent, found, trip) == ("flight", code, "t1") and "canceled" in what
    keep_booking(b.url, "flight", code, "ops", "traveller was told")
    assert conflicting_bookings(b.url) == []


def test_our_own_cancellation_is_no_conflict(regions, monkeypatch):
    a, _ = regions
    code = a.create("FL", OFFER, "k1", "t1")["confirmation"]
    cancel = a._supplier.cancel
    # a comparison runs between the supplier's cancellation and ours
    monkeypatch.setattr(a._supplier, "cancel", lambda *x: (cancel(*x), a.compare()))
    assert a.cancel(code)["status"] == "canceled" and conflicting_bookings(a.url) == []


def test_an_agent_with_a_supplier_works_like_one_without(regions, monkeypatch):
    """The whole agent: a crash after the order, and a repeated message."""
    from travel_a2a.a2a import A2AClient, A2AServer, InProcessTransport
    from travel_a2a.agents import build_flight_agent
    from travel_a2a.config import Settings
    from travel_a2a.services import FlightService
    a, _ = regions
    a.compare()
    storage = PostgresStorage(a.url, "flight", a)
    assert storage.works()
    monkeypatch.setattr("travel_a2a.agents.flight_agent.open_storage", lambda *_: storage)
    agent = A2AClient(InProcessTransport(A2AServer(build_flight_agent(Settings(), FlightService(a)))))
    task = agent.send_message("Fly from Paris to Rome on 2031-06-10 for 1 person")
    task = agent.send_message("cheapest", task_id=task.id)
    task = agent.send_message("Ada Lovelace", task_id=task.id)
    code = task.artifacts[-1].parts[0].data["confirmation"]
    assert [b["code"] for b in a._supplier.bookings("flight", 1)] == [code]
    with a._db.connect() as conn:
        conn.execute("UPDATE region.state SET replaced_by = 2")
    assert not storage.works()              # so /readyz fails, and the gateway sends nobody here


# ------------------------------------------------------------------ the web page
def test_the_page_says_that_another_region_works_now(regions):
    from travel_a2a.web.health import MESSAGES, Health, SystemDown
    a, _ = regions
    health = Health(None, a.url, region="a")
    health._region, health._db = a._region, a._db

    async def scenario():
        assert await health.usable("database")
        health.refuse_if_replaced()
        await asyncio.to_thread(a._region.replaced, 2)
        health._answers.clear()             # an answer counts for some seconds
        await health.database()
        with pytest.raises(SystemDown) as down:
            health.refuse_if_replaced()
        assert str(down.value) == MESSAGES["region"]
        with pytest.raises(SystemDown):     # nothing is started or approved here either
            await health.guard(lambda: 1 / 0)
    asyncio.run(scenario())
