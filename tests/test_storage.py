"""Agents keep no state in the process: restarts, retries and several copies of an agent.

Every test runs on the in-memory store and, with A2A_TEST_DATABASE_URL, on Postgres."""
import json
import threading
from concurrent.futures import ThreadPoolExecutor
from concurrent.futures import TimeoutError as FutureTimeout

import pytest

from tests.test_claude_brain import FakeClaude, text, tool
from travel_a2a.a2a import A2AClient, A2AError, A2AServer, InProcessTransport, TaskState
from travel_a2a.a2a.server import INTERNAL_ERROR
from travel_a2a.agents import build_flight_agent, flight_agent
from travel_a2a.config import Settings
from travel_a2a.storage import MemoryStorage, StorageError, open_storage

SEARCH = "Fly from Paris to Rome on 2027-06-10 for 1 person"


@pytest.fixture(params=["memory", "postgres"])
def new_agent(request, monkeypatch):
    """Call it for a new Flight Agent process: new objects, same store."""
    if request.param == "postgres":
        request.getfixturevalue("database_url")
    else:
        shared = MemoryStorage()
        monkeypatch.setattr(flight_agent, "open_storage", lambda *_: shared)

    def build(fake=None):
        agent = build_flight_agent(Settings(mode="claude" if fake else "mock"), client=fake)
        return A2AClient(InProcessTransport(A2AServer(agent)))
    return build


def storage_of(client):
    return client.transport.server.storage


def die_before_commit(client, monkeypatch):
    """The next turn does all its work, then the process 'dies' before saving it."""
    storage = storage_of(client)
    real_turn = storage.turn

    class Dying:
        def __init__(self, context_id):
            self._cm = real_turn(context_id)

        def __enter__(self):
            turn = self._cm.__enter__()

            def commit(*_):
                raise StorageError("process died")
            turn.commit = commit
            return turn

        def __exit__(self, *exc):
            return self._cm.__exit__(*exc)
    monkeypatch.setattr(storage, "turn", Dying)


def crash(client, monkeypatch, *args, **kwargs):
    with monkeypatch.context() as m:
        die_before_commit(client, m)
        with pytest.raises(A2AError) as e:
            client.send_message(*args, **kwargs)
    assert e.value.code == INTERNAL_ERROR        # an error that callers retry


def ready_to_book(client):
    t = client.send_message(SEARCH)
    return client.send_message("1", task_id=t.id)      # now asks for the passenger's name


def test_each_turn_can_run_in_a_new_process(new_agent):
    t = new_agent().send_message(SEARCH)
    t = new_agent().send_message("1", task_id=t.id)
    t = new_agent().send_message("Alan Turing", task_id=t.id)
    assert t.state == TaskState.COMPLETED and len(t.history) == 6
    code = t.artifacts[0].data["confirmation"]
    assert new_agent().get_task(t.id).to_dict() == t.to_dict()
    cancel = new_agent().send_message("", {"action": "cancel_booking", "confirmation": code})
    assert cancel.artifacts[0].data["status"] == "canceled"
    assert len(new_agent().list_tasks(t.context_id)) == 1


def test_retry_after_a_crash_on_the_first_message_keeps_the_task(new_agent, monkeypatch):
    first = new_agent()
    crash(first, monkeypatch, SEARCH, message_id="m1")
    task_id = storage_of(first).find_message("m1")
    t = new_agent().send_message(SEARCH, message_id="m1")
    assert t.id == task_id and len(t.history) == 2     # one user turn, one reply
    assert len(new_agent().list_tasks()) == 1


def test_crash_right_after_booking_does_not_book_twice(new_agent, monkeypatch):
    first = new_agent()
    t = ready_to_book(first)
    crash(first, monkeypatch, "Alan Turing", task_id=t.id, message_id="m1")
    made = storage_of(first).bookings.by_key(f"{t.id}:book")
    assert made and first.get_task(t.id).state == TaskState.INPUT_REQUIRED   # booked, not saved

    retried = new_agent().send_message("Alan Turing", task_id=t.id, message_id="m1")
    assert retried.state == TaskState.COMPLETED
    assert retried.artifacts[0].data["confirmation"] == made["confirmation"]
    assert made["confirmation"] in retried.reply_text


def test_canceling_a_task_undoes_a_booking_it_never_reported(new_agent, monkeypatch):
    first = new_agent()
    t = ready_to_book(first)
    crash(first, monkeypatch, "Alan Turing", task_id=t.id)
    assert new_agent().cancel_task(t.id).state == TaskState.CANCELED
    assert storage_of(first).bookings.by_key(f"{t.id}:book")["status"] == "canceled"


def test_two_copies_get_the_same_message(new_agent):
    t = ready_to_book(new_agent())
    copies = [new_agent() for _ in range(6)]
    start = threading.Barrier(len(copies))

    def send(client):
        start.wait()
        return client.send_message("Alan Turing", task_id=t.id, message_id="m1")
    with ThreadPoolExecutor(len(copies)) as pool:
        results = list(pool.map(send, copies))
    assert len({r.artifacts[0].data["confirmation"] for r in results}) == 1
    assert {len(r.history) for r in results} == {6}


def test_two_copies_get_the_same_new_message(new_agent):
    copies = [new_agent() for _ in range(6)]
    start = threading.Barrier(len(copies))

    def send(client):
        start.wait()
        return client.send_message(SEARCH, message_id="m1")
    with ThreadPoolExecutor(len(copies)) as pool:
        results = list(pool.map(send, copies))
    assert len({r.id for r in results}) == 1
    assert len(new_agent().list_tasks()) == 1


def search_step(_):
    return [tool("search_flights", {"origin": "Paris", "destination": "Rome",
                                    "depart_date": "2027-06-10", "passengers": 1,
                                    "cabin": "economy"}, "s1")]


def book_step(index, id_="b1"):
    def step(msgs):
        offer = json.loads(msgs[2]["content"][0]["content"])[index]
        return [tool("book_flight", {"flight_id": offer["flight_id"], "depart": offer["depart"],
                                     "passenger_name": "Ada Lovelace"}, id_)]
    return step


def test_claude_conversation_moves_to_a_new_process(new_agent, monkeypatch):
    first = new_agent(FakeClaude([search_step, [text("Which one?")]]))
    t = first.send_message(SEARCH)
    # another process books an offer that only the first one searched for, then dies
    second = new_agent(FakeClaude([book_step(0), [text("Booked!")]]))
    crash(second, monkeypatch, "1, Ada Lovelace", task_id=t.id, message_id="m1")
    # the third one recovers without asking the model: a second answer could differ
    silent = FakeClaude([])
    t = new_agent(silent).send_message("1, Ada Lovelace", task_id=t.id, message_id="m1")
    assert t.state == TaskState.COMPLETED and silent.calls == []
    # the next task in the same conversation still knows about the booking
    later = FakeClaude([[text("Yes, it is booked.")]])
    new_agent(later).send_message("Is it booked?", context_id=t.context_id)
    assert t.artifacts[0].data["confirmation"] in json.dumps(later.calls[0]["messages"])


def test_claude_failure_after_booking_still_reports_it(new_agent):
    def api_down(_):
        raise RuntimeError("overloaded")
    t = new_agent(FakeClaude([search_step, book_step(0), api_down])).send_message(SEARCH)
    assert t.state == TaskState.COMPLETED
    assert t.artifacts[0].data["confirmation"] in t.reply_text


def test_one_task_cannot_book_two_different_offers(new_agent):
    fake = FakeClaude([search_step, book_step(0), book_step(1, "b2"), [text("Done.")]])
    t = new_agent(fake).send_message(SEARCH)
    result = fake.calls[-1]["messages"][-2]["content"][0]
    assert result["is_error"] and "already has flight booking" in result["content"]
    assert t.state == TaskState.COMPLETED and len(t.artifacts) == 1


# ------------------------------------------------------------- Postgres only
def test_losing_the_lock_connection_stops_the_commit(database_url, monkeypatch):
    import psycopg
    agent = build_flight_agent(Settings())
    c = A2AClient(InProcessTransport(A2AServer(agent)))
    t = c.send_message(SEARCH)
    real = agent.process

    def lose_connection(task, message, turn):
        real(task, message, turn)
        with psycopg.connect(database_url, autocommit=True) as conn:
            conn.execute("SELECT pg_terminate_backend(%s)", (turn._conn.info.backend_pid,))
    monkeypatch.setattr(agent, "process", lose_connection)
    with pytest.raises(A2AError) as e:
        c.send_message("1", task_id=t.id, message_id="m1")
    assert e.value.code == INTERNAL_ERROR
    assert len(c.get_task(t.id).history) == 2           # nothing of that turn was saved
    monkeypatch.undo()
    monkeypatch.setenv("A2A_DATABASE_URL", database_url)
    again = A2AClient(InProcessTransport(A2AServer(build_flight_agent(Settings()))))
    assert "full name" in again.send_message("1", task_id=t.id, message_id="m1").reply_text


def test_conversation_lock_excludes_other_copies_until_released(database_url, monkeypatch):
    from travel_a2a.storage import postgres
    monkeypatch.setattr(postgres, "LOCK_TIMEOUT_MS", 200)
    a, b = open_storage(database_url, "flight"), open_storage(database_url, "flight")
    with a.turn("ctx"):
        with b.turn("another-ctx"):
            pass
        with pytest.raises(StorageError, match="still working"):
            with b.turn("ctx"):
                pass
    with b.turn("ctx"):
        pass


def test_unreachable_database_is_a_retryable_error():
    url = "postgresql://nobody:secret@127.0.0.1:9/none"
    settings = Settings(database_url=url)
    assert "secret" not in repr(settings)
    c = A2AClient(InProcessTransport(A2AServer(build_flight_agent(settings))))
    with pytest.raises(A2AError) as e:
        c.send_message("hi")
    assert e.value.code == INTERNAL_ERROR and "secret" not in str(e.value)


# ---------------------------------------------- settling a message without a reply
def confirmed(client):
    storage = storage_of(client)
    return [t.id for t in storage.list_tasks()
            if (storage.bookings.by_key(f"{t.id}:book") or {}).get("status") == "confirmed"]


def test_settle_reports_what_a_processed_message_did(new_agent):
    t = ready_to_book(new_agent())
    done = new_agent().send_message("Alan Turing", task_id=t.id, message_id="m1")
    for _ in range(2):
        task, processed = new_agent().settle_message("m1", task_id=t.id)
        assert processed and task.to_dict() == done.to_dict()


def test_a_settled_message_can_never_book(new_agent):
    """The message was still on its way when the caller gave up on it."""
    t = ready_to_book(new_agent())
    task, processed = new_agent().settle_message("m1", task_id=t.id)
    assert not processed and task.state == TaskState.INPUT_REQUIRED     # the task goes on
    late = new_agent().send_message("Alan Turing", task_id=t.id, message_id="m1")
    assert late.state == TaskState.INPUT_REQUIRED and not confirmed(new_agent())
    assert new_agent().send_message("Alan Turing", task_id=t.id).state == TaskState.COMPLETED


def test_a_settled_first_message_starts_nothing(new_agent):
    task, processed = new_agent().settle_message("m1")
    assert not processed and task.state == TaskState.CANCELED
    assert new_agent().send_message(SEARCH, message_id="m1").state == TaskState.CANCELED


def test_settle_finds_a_booking_of_a_crashed_turn(new_agent, monkeypatch):
    first = new_agent()
    t = ready_to_book(first)
    crash(first, monkeypatch, "Alan Turing", task_id=t.id, message_id="m1")
    task, processed = new_agent().settle_message("m1", task_id=t.id)
    assert processed and task.state == TaskState.COMPLETED
    code = task.artifacts[0].data["confirmation"]
    assert storage_of(first).bookings.get(code)["status"] == "confirmed"


def test_settle_waits_for_a_turn_that_is_still_running(new_agent, monkeypatch):
    slow = new_agent()
    t = ready_to_book(slow)
    agent, booking, go_on = slow.transport.server.agent, threading.Event(), threading.Event()
    real = agent.booker

    def held_up(*args):
        booking.set()
        assert go_on.wait(10)
        return real(*args)
    monkeypatch.setattr(agent.brain.spec, "book",
                        lambda offer, s, permit: permit.book(held_up, offer, s["passenger_name"]))
    with ThreadPoolExecutor(2) as pool:
        turn = pool.submit(slow.send_message, "Alan Turing", task_id=t.id, message_id="m1")
        assert booking.wait(10)
        settled = pool.submit(new_agent().settle_message, "m1", task_id=t.id)
        with pytest.raises(FutureTimeout):
            settled.result(0.5)
        go_on.set()
        assert settled.result(10)[1] and settled.result()[0].to_dict() == turn.result().to_dict()


def test_an_error_after_the_booking_undoes_it(new_agent, monkeypatch):
    client = new_agent()
    t = ready_to_book(client)

    def broken(_):
        raise RuntimeError("cannot format")
    monkeypatch.setattr(client.transport.server.agent.brain.spec, "format_booking", broken)
    failed = client.send_message("Alan Turing", task_id=t.id)
    assert failed.state == TaskState.FAILED and not confirmed(client)
    assert storage_of(client).bookings.by_key(f"{t.id}:book")["status"] == "canceled"


def test_an_error_that_cannot_be_undone_is_retried(new_agent, monkeypatch):
    client = new_agent()
    t = ready_to_book(client)
    agent = client.transport.server.agent
    with monkeypatch.context() as m:
        def broken(*_):
            raise RuntimeError("no luck")
        m.setattr(agent.brain.spec, "format_booking", broken)
        m.setattr(agent, "canceller", broken)
        with pytest.raises(A2AError) as e:
            client.send_message("Alan Turing", task_id=t.id, message_id="m1")
        assert e.value.code == INTERNAL_ERROR
    again = new_agent().send_message("Alan Turing", task_id=t.id, message_id="m1")
    assert again.state == TaskState.COMPLETED and len(confirmed(client)) == 1


def test_a_canceled_booking_is_not_reported_as_booked(new_agent, monkeypatch):
    first = new_agent()
    t = ready_to_book(first)
    crash(first, monkeypatch, "Alan Turing", task_id=t.id, message_id="m1")
    storage_of(first).bookings.cancel(storage_of(first).bookings.by_key(f"{t.id}:book")["confirmation"])
    again = new_agent().send_message("Alan Turing", task_id=t.id, message_id="m1")
    assert again.state == TaskState.FAILED and "start a new request" in again.reply_text


def test_bookings_remember_their_trip(database_url):
    from travel_a2a.storage.postgres import confirmed_bookings
    c = A2AClient(InProcessTransport(A2AServer(build_flight_agent(Settings()))))
    t = c.send_message(SEARCH, trip_id="trip-7")
    t = c.send_message("1", task_id=t.id, trip_id="trip-7")
    t = c.send_message("Alan Turing", task_id=t.id, trip_id="trip-7")
    code = t.artifacts[0].data["confirmation"]
    (agent, found, trip, age), = confirmed_bookings(database_url, 0, 60)
    assert (agent, found, trip) == ("flight", code, "trip-7") and 0 <= age < 60
    assert confirmed_bookings(database_url, 60, 120) == []      # too young
    c.send_message("", {"action": "cancel_booking", "confirmation": code})
    assert confirmed_bookings(database_url, 0, 60) == []


def test_an_older_database_gets_the_new_column(database_url):
    import psycopg
    from travel_a2a.storage import postgres
    with psycopg.connect(database_url, autocommit=True) as conn:
        conn.execute(postgres.SCHEMA)
        conn.execute("ALTER TABLE bookings DROP COLUMN trip_id")
    c = A2AClient(InProcessTransport(A2AServer(build_flight_agent(Settings()))))
    assert c.send_message("Alan Turing", task_id=ready_to_book(c).id).state == TaskState.COMPLETED
