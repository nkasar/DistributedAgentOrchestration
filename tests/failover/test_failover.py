"""Kill parts of the real, distributed system in the middle of a trip.

Slow (about two minutes) and needs Docker, so it only runs when asked for:

    $env:A2A_FAILOVER_TESTS = "1"; python -m pytest -q tests/failover

It starts its own containers and removes them afterwards. See docs/DISTRIBUTED.md.
"""
import http.client
import json
import os
import subprocess
import threading
import time
import urllib.error
from concurrent.futures import ThreadPoolExecutor

import pytest

if os.environ.get("A2A_FAILOVER_TESTS") != "1":
    pytest.skip("set A2A_FAILOVER_TESTS=1 to run the failover tests", allow_module_level=True)

from tests.failover.system import (COMPOSE, FINISH, NAME, START, System,  # noqa: E402
                                   frozen_after_booking, roll, run, wait_for)


@pytest.fixture(scope="module")
def running():
    system = System()
    try:
        system.compose("up", "-d", "--build", "--wait", timeout=900)
        yield system
    finally:
        system.compose("down", "-v", "--timeout", "1")


@pytest.fixture
def system(running):
    running.up()            # two healthy copies of everything, whatever the last test did
    return running


@pytest.fixture
def trip(system):
    trip = system.new_trip()
    trip.say_all(START)     # the next message is the passenger's name, which books the flight
    system.clear_bookings()     # so that bookings() shows this trip only
    return trip


def finish_and_check(system, trip, flight):
    """The trip completes with the flight booked before the failure, and nothing twice."""
    status = trip.say_all(FINISH)["status"]
    assert status["outcome"] == "completed"
    assert status["bookings"]["flight"] == flight
    assert system.bookings() == [("flight", flight, "confirmed"),
                                 ("hotel", status["bookings"]["hotel"], "confirmed")]
    assert trip.flight_task_messages(NAME) == 1     # the turn was saved exactly once


def test_worker_killed_during_a_call(system, trip):
    with frozen_after_booking(system, trip) as (frozen, turn):
        system.kill(trip.worker_on_call())
        killed = time.monotonic()
        assert not turn.done()
    assert frozen.booking in turn.result(100)["reply"]
    assert time.monotonic() - killed < 60       # heartbeats: not the 5-minute call timeout
    assert len(system.containers("worker")) == 1
    finish_and_check(system, trip, frozen.booking)


def test_agent_killed_right_after_booking(system, trip):
    with frozen_after_booking(system, trip) as (frozen, turn):
        system.kill(frozen.agent)
    assert frozen.booking in turn.result(100)["reply"]
    assert len(system.containers("flight")) == 1
    finish_and_check(system, trip, frozen.booking)


def test_agent_loses_its_lock_connection(system, trip):
    with frozen_after_booking(system, trip) as (frozen, turn):
        frozen.drop_connection()
    assert frozen.booking in turn.result(100)["reply"]
    assert len(system.containers("flight")) == 2       # nobody died; only the turn was refused
    finish_and_check(system, trip, frozen.booking)


def test_postgres_crashes_during_a_turn(system, trip):
    with frozen_after_booking(system, trip) as (frozen, turn):
        old = system.roller.leader()
        system.kill(system.containers("postgres")[0])
        wait_for("the other copy to take over", lambda: system.roller.leader() != old, 40)
    assert frozen.booking in turn.result(100)["reply"]
    finish_and_check(system, trip, frozen.booking)


def test_flight_is_rolled_back_when_every_hotel_agent_is_down(system, trip):
    """Also kills the Flight Agent copy that made the booking: another one must cancel it. The
    trip is closed only when the hotel agents are back and say that nothing is booked there."""
    with frozen_after_booking(system, trip) as (frozen, turn):
        booked_by = frozen.agent
    turn.result(100)
    # the hotel agent's first question arrived with that turn; now take the agents away
    system.kill(booked_by, *system.containers("hotel"))
    assert "3. Cancel everything" in trip.say(FINISH[0])["reply"]
    result = trip.say("3")
    assert "I'm canceling the trip" in result["reply"]
    assert result["status"]["outcome"] == "compensating"
    canceled = [("flight", frozen.booking, "canceled")]
    wait_for("the flight to be canceled", lambda: system.bookings() == canceled)
    # the rollback itself must survive the loss of a worker
    system.kill(system.containers("worker")[0])
    system.up()
    status = wait_for("the rollback to finish", lambda: (
        s := trip.status())["outcome"] != "compensating" and s, timeout=60)
    assert status["outcome"] == "compensated" and system.bookings() == canceled


def test_a_forgotten_booking_is_found_and_canceled(system, trip):
    """The safety net: a hotel that no trip knows, for example after a manual restore."""
    status = trip.say_all([NAME, *FINISH])["status"]
    assert status["outcome"] == "completed"
    with system.database() as db:
        assert {row[0] for row in db.execute("SELECT trip_id FROM trips.bookings")} == {trip.id}
        db.execute("INSERT INTO hotel.bookings (confirmation, agent, status, details, trip_id) VALUES"
                   " ('HTLOST01', 'hotel', 'confirmed', '{\"type\": \"hotel\"}', %s)", (trip.id,))
    report = system.compose("exec", "-T", "worker", "python", "main.py", "temporal-reconcile",
                            "--min-age", "0", "--address", "temporal:7233")
    assert "HTLOST01" in report and "Canceled" in report
    found = {code: state for _, code, state in system.bookings()}
    assert found.pop("HTLOST01") == "canceled" and set(found.values()) == {"confirmed"}


def test_a_hanging_hotel_agent_costs_only_those_who_need_it(system, trip):
    """Frozen containers accept connections and never answer: the slowest kind of outage."""
    later, others = ([system.new_trip() for _ in range(n)] for n in (4, 3))
    for t in (trip, *later):
        t.say_all(START)
    hotels = system.containers("hotel")

    def timed(t, text):
        began = time.monotonic()
        return t.say(text)["reply"], time.monotonic() - began
    run("docker", "pause", *hotels)
    try:
        began = time.monotonic()
        first = trip.say_in_background(NAME)
        for t in others:
            for text in ("Fly from Paris to Rome on 2031-06-10 for 1 person", "cheapest", NAME):
                reply, waited = timed(t, text)
                assert waited < 1, f"{text!r} took {waited:.1f} s"
            assert "Booked" in reply
        assert not first.done()
        assert "What would you like?" in first.result(80)["reply"]
        print(f"\nfirst trip waited {time.monotonic() - began:.0f} s")
        for t in later:             # spread over more than one pause of the circuit breaker
            time.sleep(3)
            reply, waited = timed(t, NAME)
            print(f"later trip waited {waited:.2f} s")
            assert "What would you like?" in reply and waited < 2
            assert timed(t, "cancel everything")[1] < 2
        trip.say("cancel everything")
    finally:
        run("docker", "unpause", *hotels)
    for t in (trip, *later):
        wait_for("the rollback to finish", lambda: t.status()["outcome"] == "compensated", 60)
    assert sorted((a, s) for a, _, s in system.bookings()) == \
        [("flight", "canceled")] * 5 + [("flight", "confirmed")] * 3


def test_a_waiting_trip_goes_on_by_itself(system, trip):
    """The traveller waits for the hotel agents. A worker is lost meanwhile, too."""
    system.kill(*system.containers("hotel"))
    assert "Keep the flight and wait" in trip.say(NAME)["reply"]
    flight = trip.say("1")["status"]["bookings"]["flight"]
    system.kill(system.containers("worker")[0])
    assert trip.status()["hold"]["waiting"]
    system.up()
    wait_for("the trip to go on", lambda: not trip.status()["hold"], 90)
    notices = [e["text"] for e in system._web(f"/api/trips/{trip.id}/transcript")["events"]
               if e["type"] == "notice"]
    assert len(notices) == 1 and "How many nights" in notices[0]
    finish_and_check(system, trip, flight)


@pytest.mark.parametrize("service", ["temporal", "postgres"])
def test_the_page_stays_up_and_the_trip_goes_on(system, trip, service):
    def down():
        return system._web("/api/health")["down"]
    assert down() == []
    system.kill(*system.containers(service))
    name = {"temporal": "temporal", "postgres": "database"}[service]
    wait_for("the outage to be noticed", lambda: name in down(), 60)     # it waits for the other copy first
    began = time.monotonic()        # by now everyone gets the answer at once
    with pytest.raises(urllib.error.HTTPError) as e:
        trip.say(NAME)
    waited = time.monotonic() - began
    print(f"\n{service} down: answer after {waited:.1f} s")
    assert e.value.code == 503 and waited < 6
    assert "nothing new can be booked" in json.load(e.value)["detail"]
    system.up()
    wait_for("the recovery", lambda: down() == [], 60)

    def booked():       # the agents' breaker may still be open for a moment
        return "Booked!" in trip.say(NAME)["reply"]
    wait_for("the booking", booked, 60)
    finish_and_check(system, trip, trip.status()["bookings"]["flight"])


# ------------------------------------------------------------ nobody notices (docs/FAILOVER.md)
BOOKING = [*START, NAME, *FINISH]


class Travellers:
    """Some people who book one trip after the other, like the page does, until told to stop."""

    def __init__(self, system, people=3):
        self._system, self._stop = system, threading.Event()
        self.finished, self.slowest = [], 0.0
        self._pool = ThreadPoolExecutor(people)
        self._people = [self._pool.submit(self._book) for _ in range(people)]

    def _new_trip(self):
        for _ in range(30):         # the page tries again, too; an unused trip does no harm
            try:
                return self._system.new_trip()
            except (OSError, http.client.HTTPException) as e:
                if isinstance(e, urllib.error.HTTPError) and e.code not in (502, 504):
                    raise AssertionError(f"new trip: HTTP {e.code} {e.read()[:300]}") from e
                time.sleep(1)
        raise AssertionError("no new trip for 30 seconds")

    def _book(self):
        while not self._stop.is_set():
            trip, said = self._new_trip(), []
            for text in BOOKING:
                began = time.monotonic()
                result = trip.say_like_the_page(text, 45)
                took = time.monotonic() - began
                self.slowest = max(self.slowest, took)
                said.append(f"{time.strftime('%X')} {text!r} -> after {took:.1f} s: {result['reply'][:300]}")
                time.sleep(0.3)
            assert result["status"]["outcome"] == "completed", "\n".join([trip.id, *said])
            self.finished.append(result["status"]["bookings"])

    def check(self):
        """Everybody got one flight and one hotel, and nothing else exists."""
        self._stop.set()
        for person in self._people:
            person.result(120)
        expected = [(kind, trip[kind], "confirmed") for trip in self.finished for kind in trip]
        assert len(expected) == 2 * len(self.finished)
        assert sorted(self._system.bookings()) == sorted(expected)
        print(f"\n{len(self.finished)} trips booked, slowest answer {self.slowest:.1f} s")


def test_every_container_is_restarted_during_live_trips(system):
    system.clear_bookings()
    travellers = Travellers(system)
    began = time.monotonic()
    system.roller.roll(roll.ORDER)
    print(f"everything restarted in {time.monotonic() - began:.0f} s")
    travellers.check()


def test_an_upgrade_during_live_trips(system):
    system.clear_bookings()
    old = {c for s in ("postgres", "temporal", "worker", "web") for c in system.containers(s)}
    travellers = Travellers(system)
    wait_for("the first trips", lambda: travellers.finished, 60)
    system.roller.roll(["postgres", "temporal", "worker", "web"], upgrade=True)
    new = {c for s in ("postgres", "temporal", "worker", "web") for c in system.containers(s)}
    assert len(new) == len(old) == 8 and not new & old
    travellers.check()


@pytest.mark.parametrize("service", ["postgres", "temporal", "web", "help"])
def test_a_crash_of_one_copy_is_not_an_error(system, service):
    system.clear_bookings()
    travellers = Travellers(system)
    wait_for("the first trips", lambda: travellers.finished, 60)
    system.kill(system.containers(service)[0])      # Postgres: the leader
    before = len(travellers.finished)
    wait_for("trips after the crash", lambda: len(travellers.finished) >= before + 6, 90)
    travellers.check()


def test_a_failed_backup_does_not_count(system):
    def backup(command, seconds, **env):
        extra = [part for k, v in env.items() for part in ("-e", f"{k}={v}")]
        done = subprocess.run([*COMPOSE, "run", "--rm", "--no-deps", "-T", "-v", "/backups", *extra,
                               "--entrypoint", "timeout", "backup", str(seconds), "bash", "-c",
                               f"bash /etc/ha/backup.sh {command}; ls -A /backups/*.gz"],
                              capture_output=True, text=True, timeout=60)
        return done.stdout + done.stderr
    # the loop goes on for ever, so it is stopped after a few seconds
    broken = backup("run & sleep 5; kill $!", 20, REPLICATION_PASSWORD="wrong")
    assert "WARNING: the backup failed" in broken and "complete" not in broken
    assert "No such file" in broken.splitlines()[-1]
    good = backup("run & sleep 8; kill $!", 20)
    assert good.count("is complete and checked") == 1 and "WARNING" not in good


def test_a_backup_brings_trips_and_bookings_back_together(system):
    system.clear_bookings()
    done = system.new_trip()
    kept = done.say_all(BOOKING)["status"]["bookings"]
    halfway = system.new_trip()
    flight = halfway.say_all([*START, NAME])["status"]["bookings"]["flight"]
    made = system.compose("exec", "-T", "backup", "bash", "/etc/ha/backup.sh", "now")
    file = made.split("backup ")[-1].split(" ")[0]
    system.new_trip().say_all(BOOKING)          # after the backup, so it will be gone

    refused = subprocess.run([*COMPOSE, "run", "--rm", "-T", "restore", "restore", file, "--yes"],
                             capture_output=True, text=True, timeout=60)
    assert refused.returncode and "is running" in refused.stdout      # never under a live system
    system.compose("stop", timeout=180)
    system.compose("run", "--rm", "-T", "restore", "restore", file, "--yes")
    system.up()

    assert {code for _, code, _ in system.bookings()} == {*kept.values(), flight}
    assert done.status()["outcome"] == "completed"
    # the trip that was open goes on where it was
    status = halfway.say_all(FINISH)["status"]
    assert status["outcome"] == "completed" and status["bookings"]["flight"] == flight
    report = system.compose("exec", "-T", "worker", "python", "main.py", "temporal-reconcile",
                            "--report-only", "--min-age", "0", "--address", "temporal:7233")
    assert report == "Checked 4 bookings."      # none is left over, none needs a person
