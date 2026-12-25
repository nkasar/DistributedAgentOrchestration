"""Nothing stays booked that the trip doesn't know, whatever fails (Phase 6).

The faults hit the real agents: a reply gets lost after the work was done, an agent is down,
a cancellation is refused. The trips run at the same time to keep the waiting short."""
import asyncio
import json
import os
import time
import uuid
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace as NS

import pytest

pytest.importorskip("temporalio")

from temporalio.client import WorkflowHistory  # noqa: E402
from temporalio.testing import WorkflowEnvironment  # noqa: E402
from temporalio.worker import Replayer  # noqa: E402

from travel_a2a.a2a import A2AClient, A2AError, A2AServer, InProcessTransport  # noqa: E402
from travel_a2a.a2a.server import INTERNAL_ERROR  # noqa: E402
from travel_a2a.agents import build_flight_agent, build_hotel_agent  # noqa: E402
from travel_a2a.config import Settings  # noqa: E402
from travel_a2a.temporal import Decision, TripParams, TripWorkflow  # noqa: E402
from travel_a2a.temporal.cli import say  # noqa: E402
from travel_a2a.temporal.reconcile import ReconcileParams, ReconcileWorkflow, ensure_schedule  # noqa: E402
from travel_a2a.temporal.worker import make_worker  # noqa: E402

FLIGHT = "Fly from New York to Paris on 2031-12-15 for 2 people"
BOTH = FLIGHT + ", and a hotel there too"
NAME = "Ada Lovelace"
# like deploy/distributed/temporal/dynamic.yaml, only sooner
STUCK_AFTER_3 = ["--dynamic-config-value",
                 "system.numConsecutiveWorkflowTaskProblemsToTriggerSearchAttribute=3"]
HISTORIES = Path(__file__).parent / "histories"


class Faulty:
    """An agent behind a bad connection. ``fault(text, data)`` returns None, "down" (nothing
    arrives) or "lost" (the work is done, but the reply never comes)."""

    def __init__(self, agent):
        self.agent = agent
        self._client = A2AClient(InProcessTransport(A2AServer(agent)))
        self.card = self._client.card
        self.fault = lambda text, data: None

    def heal(self):
        self.fault = lambda text, data: None

    def _call(self, text, data, work):
        fault = self.fault(text, data or {})
        if fault == "down":
            raise A2AError(INTERNAL_ERROR, "cannot reach the agent")
        done = work()
        if fault == "lost":
            raise A2AError(INTERNAL_ERROR, "the reply was lost")
        return done

    def send_message(self, text="", data=None, **kw):
        return self._call(text, data, lambda: self._client.send_message(text, data, **kw))

    def settle_message(self, message_id, **kw):
        return self._call("settle", None, lambda: self._client.settle_message(message_id, **kw))

    def ping(self, seconds=2):
        self._call("ping", None, lambda: None)

    def cancel_task(self, task_id):
        return self._call("cancel_task", None, lambda: self._client.cancel_task(task_id))

    def booked(self, status="confirmed"):
        return [b["confirmation"] for b in self.agent.bookings.all() if b["status"] == status]


def always(fault):
    return lambda text, data: fault


def when(word, fault):
    return lambda text, data: fault if word in text else None


@asynccontextmanager
async def world():
    """``new_trip(...)`` starts a trip with agents, a worker and a queue of its own."""
    async with await WorkflowEnvironment.start_local(
            dev_server_existing_path=os.environ.get("TEMPORAL_DEV_SERVER_PATH"),
            dev_server_log_level="error", dev_server_extra_args=STUCK_AFTER_3) as env:
        workers = []

        async def new_trip(*, approval_over=0, **params):
            queue = f"q-{uuid.uuid4().hex[:8]}"
            settings = Settings(database_url="", rag_enabled=False, approval_over_usd=approval_over,
                                breaker_seconds=3)
            flight, hotel = Faulty(build_flight_agent(settings)), Faulty(build_hotel_agent(settings))
            conflicts = []
            found = []          # extra rows for the reconciliation job

            def bookings(min_age, max_age):
                return found + [(name, *row) for name, a in (("flight", flight), ("hotel", hotel))
                                for row in a.agent.bookings.confirmed()]
            worker = make_worker(env.client, {"flight": flight, "hotel": hotel}, queue,
                                 settings=settings, find_bookings=bookings,
                                 find_conflicts=lambda: list(conflicts))
            await worker.__aenter__()
            workers.append(worker)
            handle = await env.client.start_workflow(
                TripWorkflow.run, TripParams(**{"call_attempts": 2, "hold_seconds": 0, **params}), id=f"trip-{queue}",
                task_queue=queue)
            handle = env.client.get_workflow_handle_for(TripWorkflow.run, handle.id)

            async def chat(*texts):
                for t in texts:
                    reply = await handle.execute_update(TripWorkflow.chat, t)
                return reply

            async def status():
                return await handle.query(TripWorkflow.status)

            async def reconcile(**p):
                return await env.client.execute_workflow(
                    ReconcileWorkflow.run, ReconcileParams(min_age_seconds=0, **p),
                    id=f"r-{uuid.uuid4().hex}", task_queue=queue)
            return NS(acts=worker.activities, breakers=worker.activities.breakers, flight=flight, hotel=hotel, chat=chat, status=status, handle=handle, queue=queue,
                      reconcile=reconcile, found=found, conflicts=conflicts, result=lambda: asyncio.wait_for(handle.result(), 30))
        try:
            yield NS(client=env.client, new_trip=new_trip)
        finally:
            await asyncio.gather(*(w.__aexit__(None, None, None) for w in workers))


async def until(t, outcome, seconds=20):
    for _ in range(seconds * 10):
        status = await t.status()
        if status["outcome"] == outcome:
            return status
        await asyncio.sleep(0.1)
    raise AssertionError(f"still {status['outcome']}, not {outcome}")


def run_together(*scenarios):
    async def main():
        async with world() as w:
            results = await asyncio.gather(*(s(w) for s in scenarios), return_exceptions=True)
        for s, r in zip(scenarios, results):
            if isinstance(r, BaseException):
                raise AssertionError(f"{s.__name__}: {r!r}") from r
    asyncio.run(asyncio.wait_for(main(), 100))


# ------------------------------------------------------------------ rollback
async def rollback_continues_until_the_agents_are_back(w):
    t = await w.new_trip()
    await t.chat(BOTH, "cheapest")
    t.hotel.fault = always("down")
    t.flight.fault = when("Cancel booking", "down")
    reply = await t.chat(NAME)
    assert "rolling back" in reply and "rolled back" not in reply       # it isn't true yet
    status = await t.status()
    assert status["outcome"] == "compensating" and len(status["undoing"]) == 2
    code, = t.flight.booked()
    assert code in str(status["undoing"])
    assert "still undoing" in await t.chat("hello?")                    # and it still answers
    t.flight.heal()
    for _ in range(100):            # the hotel's outage doesn't hold up the flight
        if not t.flight.booked():
            break
        await asyncio.sleep(0.1)
    assert (await t.status())["outcome"] == "compensating" and not t.flight.booked()
    t.hotel.heal()
    result = await t.result()
    assert result.outcome == "compensated" and result.canceled["flight"]["confirmation"] == code
    await Replayer(workflows=[TripWorkflow]).replay_workflow(await t.handle.fetch_history())


async def rollback_that_never_works_ends_with_a_person(w):
    t = await w.new_trip(rollback_timeout_seconds=4)
    await t.chat(FLIGHT, "cheapest", NAME)
    t.flight.fault = always("down")
    assert "I'm canceling" in await t.handle.execute_update(TripWorkflow.cancel_trip)
    status = await until(t, "needs_attention")      # and it stays open (tests/test_repair.py)
    assert status["bookings"]["flight"] == t.flight.booked()[0]
    assert "A person has to look" in status["notes"][-1]


async def refused_cancellation_is_tried_again(w):
    t = await w.new_trip()
    await t.chat(FLIGHT, "cheapest", NAME)
    cancel, calls = t.flight.agent.canceller, []

    def refuse_four_times(code):
        calls.append(code)
        if len(calls) <= 4:
            raise ValueError("the airline says no")
        return cancel(code)
    t.flight.agent.canceller = refuse_four_times
    await t.handle.execute_update(TripWorkflow.cancel_trip)
    assert (await t.status())["outcome"] == "compensating"
    assert (await t.result()).outcome == "canceled" and not t.flight.booked() and len(calls) == 5


def test_rollback():
    run_together(rollback_continues_until_the_agents_are_back,
                 rollback_that_never_works_ends_with_a_person, refused_cancellation_is_tried_again)


# -------------------------------------------------------------- lost replies
async def lost_flight_reply_is_found_on_the_next_message(w):
    """The traveller repeats the whole request: still one flight."""
    t = await w.new_trip()
    await t.chat(FLIGHT, "cheapest")
    t.flight.fault = when(NAME, "lost")
    assert "can't tell" in await t.chat(NAME)
    assert (await t.status())["unanswered"] == ["flight"]
    reply = await t.chat(FLIGHT)
    code, = t.flight.booked()
    assert "did go through" in reply and code in reply
    assert (await t.status())["bookings"] == {"flight": code}


async def request_that_never_arrived_is_repeated(w):
    t = await w.new_trip()
    await t.chat(FLIGHT, "cheapest")
    t.flight.fault = when(NAME, "down")
    await t.chat(NAME)
    assert not t.flight.booked()
    t.flight.heal()
    assert "Booked!" in await t.chat("try again")       # it repeats the name for the traveller
    assert len(t.flight.booked()) == 1


async def nothing_new_is_booked_while_unsure(w):
    t = await w.new_trip()
    await t.chat(FLIGHT, "cheapest")
    t.flight.fault = lambda text, data: "lost" if NAME in text else "down"
    await t.chat(NAME)
    assert "can't tell" in await t.chat(FLIGHT, "cheapest")
    assert (await t.status())["unanswered"] == ["flight"] and len(t.flight.booked()) == 1
    t.flight.heal()
    # the circuit breaker is still open, so the cancellation follows a little later
    assert "I'll keep trying" in await t.handle.execute_update(TripWorkflow.cancel_trip)
    assert (await t.result()).outcome == "canceled" and not t.flight.booked()


async def lost_hotel_reply_is_found_at_once(w):
    """Only the reply was lost, so there is no reason to give up the flight."""
    t = await w.new_trip()
    await t.chat(BOTH, "cheapest", NAME, "4 nights")
    t.hotel.fault = when("option", "lost")
    assert "Booked!" in await t.chat("option 1")
    result = await t.result()
    assert result.outcome == "completed" and set(result.bookings) == {"flight", "hotel"}
    assert len(t.hotel.booked()) == 1


async def lost_hotel_reply_leaves_no_hotel(w):
    t = await w.new_trip()
    await t.chat(BOTH, "cheapest", NAME, "4 nights")
    t.hotel.fault = lambda text, data: "lost" if "option" in text else "down"
    assert "rolling back" in await t.chat("option 1")
    assert t.hotel.booked()
    t.hotel.heal()
    result = await t.result()
    assert result.outcome == "compensated" and set(result.canceled) == {"flight", "hotel"}
    assert not t.flight.booked() and not t.hotel.booked()


async def lost_hotel_reply_without_all_or_nothing(w):
    """The flight stays. The hotel that "failed" must not stay booked behind the scenes."""
    t = await w.new_trip(all_or_nothing=False)
    await t.chat(BOTH, "cheapest", NAME, "4 nights")
    t.hotel.fault = lambda text, data: "lost" if "option" in text else "down"
    await t.chat("option 1")
    t.hotel.heal()
    result = await t.result()
    assert result.outcome == "completed" and list(result.bookings) == ["flight"]
    assert len(t.flight.booked()) == 1 and not t.hotel.booked() and t.hotel.booked("canceled")


async def trip_expires_with_a_lost_reply(w):
    t = await w.new_trip(idle_timeout_seconds=4)
    await t.chat(FLIGHT, "cheapest")
    t.flight.fault = when(NAME, "lost")
    await t.chat(NAME)
    result = await t.result()
    assert result.outcome == "expired" and not t.flight.booked() and not result.bookings


async def lost_reply_survives_continue_as_new(w):
    t = await w.new_trip(max_turns_per_run=1)
    await t.chat(FLIGHT, "cheapest")
    t.flight.fault = when(NAME, "lost")
    await t.chat(NAME)
    assert "did go through" in await t.chat("try again")
    assert (await t.status())["runs_continued"] and len(t.flight.booked()) == 1


async def lost_approval_counts(w):
    """Ann's approval booked the flight, but the reply was lost. Bob's "no" comes too late."""
    t = await w.new_trip(approval_over=1)
    await t.chat(FLIGHT, "cheapest", NAME)
    pending = (await t.status())["pending_approval"]
    t.flight.fault = when("was approved", "lost")

    async def decide(yes, by):
        return await t.handle.execute_update(
            TripWorkflow.decide, Decision(pending["request_id"], yes, by))
    assert "decide again later" in await decide(True, "Ann")
    assert t.flight.booked()[0] in await decide(False, "Bob")
    status = await t.status()
    assert status["bookings"] and not status["pending_approval"]
    assert "approved by Ann" in status["notes"][-1]


def test_lost_replies():
    run_together(lost_flight_reply_is_found_on_the_next_message, request_that_never_arrived_is_repeated,
                 nothing_new_is_booked_while_unsure, lost_hotel_reply_leaves_no_hotel,
                 lost_hotel_reply_is_found_at_once,
                 lost_hotel_reply_without_all_or_nothing, trip_expires_with_a_lost_reply,
                 lost_reply_survives_continue_as_new, lost_approval_counts)


# ----------------------------------------------- resent messages, changed offers
async def resent_message_counts_once(w):
    t = await w.new_trip(max_turns_per_run=1)       # the repeat reaches another run
    first = await say(t.handle, FLIGHT, "message-1")
    assert await say(t.handle, FLIGHT, "message-1") == first
    await t.chat("cheapest")
    assert await say(t.handle, FLIGHT, "message-1") == first
    assert (await t.status())["turns"] == 2


async def message_that_ended_the_trip_can_be_resent(w):
    t = await w.new_trip()
    await t.chat(FLIGHT, "cheapest", NAME)
    first = await say(t.handle, "no", "message-9")
    assert (await t.result()).outcome == "completed"
    assert await say(t.handle, "no", "message-9") == first


async def last_message_keeps_the_outcome_of_a_long_trip(w):
    """A trip that ends while it moves to a fresh run must not come back as "open"."""
    t = await w.new_trip(max_turns_per_run=1)
    await t.chat(FLIGHT, "cheapest")

    def slow(text, data):
        if NAME in text:
            time.sleep(1)
    t.flight.fault = slow
    await asyncio.sleep(0.5)        # the new run is idle, so the next message wakes its main loop
    booking = asyncio.create_task(t.chat(NAME))
    await asyncio.sleep(0.4)
    await t.chat("no")              # waits its turn, so the move to a new run waits for it
    await booking
    assert (await t.result()).outcome == "completed"


async def changed_price_is_shown_again(w):
    t = await w.new_trip()
    await t.chat(FLIGHT, "option 1")
    offer = t.flight.agent.canceller.__self__.search("New York", "Paris", "2031-12-15", 2)[0]
    t.flight.agent.canceller.__self__.market.changes[offer["flight_id"]] = 1.5
    reply = await t.chat(NAME)
    assert "has changed" in reply and not t.flight.booked()
    assert "Booked!" in await t.chat("option 1")
    booking, = t.flight.agent.bookings.all()
    assert booking["total_price"] == round(offer["total_price"] * 1.5, 2) and "listed" not in booking


async def approval_is_for_one_price_only(w):
    t = await w.new_trip(approval_over=1)
    await t.chat(FLIGHT, "option 1", NAME)
    service = t.flight.agent.canceller.__self__
    offer = service.search("New York", "Paris", "2031-12-15", 2)[0]
    service.market.changes[offer["flight_id"]] = None                   # sold out meanwhile
    pending = (await t.status())["pending_approval"]
    reply = await t.handle.execute_update(
        TripWorkflow.decide, Decision(pending["request_id"], True, "Ann"))
    assert "sold out" in reply and offer["flight_id"] not in reply.split("options now")[1]
    assert not t.flight.booked() and not (await t.status())["pending_approval"]
    await t.chat("option 1")                                            # a new request
    assert (await t.status())["pending_approval"]["request_id"] != pending["request_id"]


def test_resent_messages_and_changed_offers():
    run_together(resent_message_counts_once, message_that_ended_the_trip_can_be_resent,
                 last_message_keeps_the_outcome_of_a_long_trip, changed_price_is_shown_again,
                 approval_is_for_one_price_only)


# ------------------------------------------------------------ reconciliation
async def leftovers_are_canceled_and_the_rest_reported(w):
    t = await w.new_trip()
    await t.chat(FLIGHT, "cheapest", NAME, "no")
    known, = t.flight.booked()
    ended = (await t.result()) and t.handle.id
    make = t.hotel.agent.bookings.create
    leftover = make("HT", {"type": "hotel"}, trip_id=ended)["confirmation"]
    lost = make("HT", {"type": "hotel"}, trip_id="trip-nobody-knows")["confirmation"]
    nameless = make("HT", {"type": "hotel"})["confirmation"]

    report = await t.reconcile(fix=False)
    assert report.checked == 4 and not report.canceled and len(report.attention) == 3
    assert leftover in t.hotel.booked()
    report = await t.reconcile()
    assert len(report.canceled) == 1 and leftover in report.canceled[0]
    assert len(report.attention) == 2 and lost in str(report) and "1 booking(s) without" in str(report)
    assert t.flight.booked() == [known] and sorted(t.hotel.booked()) == sorted([lost, nameless])


async def open_trips_are_left_alone(w):
    t = await w.new_trip()
    await t.chat(FLIGHT, "cheapest")
    t.flight.fault = when(NAME, "lost")
    await t.chat(NAME)
    report = await t.reconcile()                # booked, but the trip is still finding out
    assert report.checked == 1 and not report.canceled and not report.attention
    await t.chat("try again")
    t.hotel.agent.bookings.create("HT", {"type": "hotel"}, trip_id=t.handle.id)
    report = await t.reconcile()
    assert len(report.attention) == 1 and not report.canceled and len(t.hotel.booked()) == 1


async def booking_that_the_supplier_has_canceled(w):
    """After a takeover: the trip counts on it, but it is gone (docs/REGIONS.md)."""
    t = await w.new_trip()
    await t.chat(FLIGHT, "cheapest", NAME)
    code, = t.flight.booked()
    t.conflicts += [("flight", code, t.handle.id, "the supplier has it as canceled"),
                    ("flight", "FLOTHER", t.handle.id, "the supplier has it as canceled"),
                    ("flight", code, "trip-nobody-knows", "the supplier has it as canceled")]
    t.flight.agent.bookings.cancel(code)
    report = await t.reconcile()
    assert len(report.attention) == 1 and code in report.attention[0] and "counts on it" in report.attention[0]
    await t.chat("no")                          # the same when the trip has ended
    await t.result()
    assert len((await t.reconcile()).attention) == 1


async def schedule_can_be_set_up_twice(w):
    t = await w.new_trip()
    await ensure_schedule(w.client, 60, True, t.queue)
    await ensure_schedule(w.client, 30, False, t.queue)
    seen = await w.client.get_schedule_handle("reconcile-bookings").describe()
    assert seen.schedule.spec.intervals[0].every.total_seconds() == 1800


def test_reconciliation():
    run_together(leftovers_are_canceled_and_the_rest_reported, open_trips_are_left_alone,
                 booking_that_the_supplier_has_canceled, schedule_can_be_set_up_twice)


# ------------------------------------------------------------------ upgrades
@pytest.mark.parametrize("path", sorted(HISTORIES.glob("*.json")), ids=lambda p: p.stem)
def test_trips_from_before_this_version_still_replay(path):
    """Recorded with older code: before the durable rollback, and before the choices of
    Phase 8 (phase7_*). If this fails, trips that are
    already running would get stuck after an upgrade."""
    history = WorkflowHistory.from_json(path.stem, json.loads(path.read_text(encoding="utf-8")))
    asyncio.run(Replayer(workflows=[TripWorkflow]).replay_workflow(history))
