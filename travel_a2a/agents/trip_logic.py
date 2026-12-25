"""Orchestration rules for one trip, shared by both engines.

This module is deliberately *deterministic*: no I/O, clocks or random IDs.
All contact with other agents goes through the ``call`` function that the
engine supplies:

* the in-memory engine (``TravelAgent``) calls the A2A client directly;
* the Temporal engine (``TripWorkflow``) runs the call as an activity.

Because of that, the same code can run inside a Temporal workflow, where it is
replayed from history after a crash.
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import date
from typing import Any, Awaitable, Callable, Protocol

from ..a2a.models import Task, TaskState
from ..brains import extractors as ex
from ..services.hotels import normalize_area


@dataclass
class RemoteReply:
    """The part of a remote A2A Task the orchestrator needs (JSON-friendly)."""
    agent: str                      # "flight" | "hotel"
    agent_name: str                 # from the Agent Card, e.g. "Flight Agent"
    task_id: str
    context_id: str
    state: str                      # TaskState value
    reply: str
    artifacts: list[dict] = field(default_factory=list)
    approval: dict | None = None    # {request_id, amount, description}: a person must decide
    usage: dict | None = None       # {tokens, cost_usd} the agent spent on this message
    unavailable: bool = False       # not from the agent: it could not be reached

    @property
    def task_state(self) -> TaskState:
        return TaskState(self.state)

    @staticmethod
    def from_task(agent: str, agent_name: str, task: Task) -> "RemoteReply":
        message = task.status.message
        return RemoteReply(agent=agent, agent_name=agent_name, task_id=task.id,
                           context_id=task.context_id, state=task.state.value,
                           reply=task.reply_text, artifacts=[a.data for a in task.artifacts],
                           approval=message.data.get("approval_required") if message else None,
                           usage=(message.metadata or {}).get("usage") if message else None)


@dataclass
class RemoteTaskRef:
    task_id: str
    context_id: str
    state: TaskState


@dataclass
class Trip:
    phase: str = "flight"            # flight -> offer_hotel -> hotel -> done
    want_hotel: bool | None = None
    refs: dict[str, RemoteTaskRef] = field(default_factory=dict)
    bookings: dict[str, dict] = field(default_factory=dict)
    canceled: dict[str, dict] = field(default_factory=dict)  # compensated bookings
    user_texts: list[str] = field(default_factory=list)
    history: list[dict] = field(default_factory=list)  # Claude-mode conversation

    @property
    def done(self) -> bool:
        return self.phase == "done"


def trip_to_dict(trip: Trip) -> dict[str, Any]:
    """JSON-friendly snapshot (used to carry a trip across Temporal continue-as-new)."""
    return {
        "phase": trip.phase, "want_hotel": trip.want_hotel,
        "refs": {k: {"task_id": r.task_id, "context_id": r.context_id, "state": r.state.value}
                 for k, r in trip.refs.items()},
        "bookings": trip.bookings, "canceled": trip.canceled,
        "user_texts": trip.user_texts, "history": trip.history,
    }


def trip_from_dict(d: dict[str, Any]) -> Trip:
    return Trip(
        phase=d["phase"], want_hotel=d.get("want_hotel"),
        refs={k: RemoteTaskRef(r["task_id"], r["context_id"], TaskState(r["state"]))
              for k, r in d.get("refs", {}).items()},
        bookings=dict(d.get("bookings", {})), canceled=dict(d.get("canceled", {})),
        user_texts=list(d.get("user_texts", [])), history=list(d.get("history", [])),
    )


# call(agent, text, data, task_id, context_id) -> RemoteReply
Call = Callable[[str, str, "dict | None", "str | None", "str | None"], Awaitable[RemoteReply]]


def target_for(trip: Trip, agent: str, new_task: bool) -> tuple[str | None, str | None]:
    """Continue the agent's open task, or start a new one in the same context."""
    ref = trip.refs.get(agent)
    if ref and not ref.state.is_terminal and not new_task:
        return ref.task_id, None
    return None, ref.context_id if ref else None


BOOKING_AGENTS = ("flight", "hotel")
HELP = "help"          # the Help Desk Agent (RAG over the travel help guide)
CANCEL_ACTION = "cancel_booking"


def record(trip: Trip, r: RemoteReply) -> None:
    if r.unavailable and r.agent == "flight":
        return                      # its task still waits there; the traveller can go on later
    trip.refs[r.agent] = RemoteTaskRef(r.task_id, r.context_id, r.task_state)
    if r.agent in BOOKING_AGENTS and r.task_state == TaskState.COMPLETED and r.artifacts:
        booking = r.artifacts[-1]
        if booking.get("status") == "canceled":
            trip.canceled[r.agent] = booking
            if trip.bookings.get(r.agent, {}).get("confirmation") == booking.get("confirmation"):
                del trip.bookings[r.agent]
        else:
            trip.bookings[r.agent] = booking


async def send(trip: Trip, call: Call, agent: str, text: str, data: dict | None = None,
               new_task: bool = False) -> RemoteReply:
    task_id, context_id = target_for(trip, agent, new_task)
    r = await call(agent, text, data, task_id, context_id)
    record(trip, r)
    return r


def relay(r: RemoteReply) -> str:
    return f"[{r.agent_name}] {r.reply}"


def hotel_facts_from_flight(flight: dict) -> dict[str, Any]:
    """Agent-to-agent hand-off: what the hotel agent can reuse from a flight booking."""
    return {"city": flight["destination"], "check_in": flight["arrive"][:10],
            "guests": flight["passengers"], "guest_name": flight["passenger_name"]}


class EarlySearch(Protocol):
    """Runs the hotel search in the background while the flight is being chosen. Only an
    engine that can do that supplies one."""

    def today(self) -> date:
        """From the engine: a replay must see the same date, so no reading of the clock here."""

    def start(self, facts: dict[str, Any]) -> None:
        """Begin, unless there is already a search. Must not wait for it."""

    async def take(self) -> RemoteTaskRef | None:
        """The hotel task with the results, or None if there is nothing usable."""


def _stay(texts: list[str], today: date) -> dict[str, Any]:
    """Nights and area; the latest mention counts."""
    nights = [n for n in (ex.nights(t, today) for t in texts) if n]
    areas = [a for a in map(normalize_area, texts) if a]
    return {**({"nights": nights[-1]} if nights else {}), **({"area": areas[-1]} if areas else {})}


def early_hotel_facts(texts: list[str], today: date) -> dict[str, Any] | None:
    """What a hotel search needs, if the traveller has already said all of it. Check-in is
    assumed to be the departure day; the booked flight's facts correct it later."""
    def latest(find: Callable[[str], Any]) -> Any:
        return next((v for v in map(find, reversed(texts)) if v), None)
    facts = {"city": latest(lambda t: ex.city_after(t, "to", "into", "arriving in")),
             "check_in": latest(lambda t: (ex.extract_dates(t, today) or [None])[0]),
             "guests": latest(ex.explicit_party_size), **_stay(texts, today)}
    return facts if all(facts.get(k) for k in ("city", "check_in", "guests", "nights")) else None


def summary(trip: Trip) -> str:
    lines = ["Your itinerary:"]
    total = 0.0
    f = trip.bookings.get("flight")
    if f:
        total += f["total_price"]
        lines.append(f"  Flight  {f['confirmation']}: {f['airline']} {f['flight_id']} "
                     f"{f['origin']} -> {f['destination']}, departs {f['depart'].replace('T', ' ')}, "
                     f"arrives {f['arrive'].replace('T', ' ')}, {f['passengers']} pax, ${f['total_price']:.2f}")
    h = trip.bookings.get("hotel")
    if h:
        total += h["total_price"]
        lines.append(f"  Hotel   {h['confirmation']}: {h['name']}, {h['check_in']} to {h['check_out']} "
                     f"({h['nights']} nights, {h['guests']} guests), ${h['total_price']:.2f}")
    if not f and not h:
        lines.append("  (nothing booked)")
    lines.append(f"  Total: ${total:.2f}")
    return "\n".join(lines)


def trip_facts(trip: Trip) -> dict[str, Any]:
    """Context handed to the Help Desk Agent so "there" or "my flight" can be resolved."""
    facts: dict[str, Any] = {}
    f, h = trip.bookings.get("flight"), trip.bookings.get("hotel")
    if f:
        facts.update(destination=f["destination"], origin=f["origin"],
                     depart_date=f["depart"][:10], cabin=f.get("cabin"))
    if h:
        facts.update(destination=h["city"], check_in=h["check_in"], check_out=h["check_out"])
    return {k: v for k, v in facts.items() if v}


def cited_sources(r: RemoteReply) -> str:
    """The sources an answer cites as [n], listed under it."""
    sources = (r.artifacts[-1].get("sources") if r.artifacts else None) or []
    cited = {int(n) for n in re.findall(r"\[(\d+)\]", r.reply)}
    lines = [f"  [{s['n']}] {s['title']} > {s['section']}"
             + (" (Wikivoyage, CC BY-SA 4.0)" if s.get("source") == "wikivoyage" else "")
             for s in sources if s.get("n") in cited]
    return ("\nSources:\n" + "\n".join(lines)) if lines else ""


def _waiting_on(trip: Trip) -> str | None:
    """The booking agent whose task is waiting for the traveller, if any."""
    for agent in BOOKING_AGENTS:
        ref = trip.refs.get(agent)
        if ref and ref.state in (TaskState.INPUT_REQUIRED, TaskState.AUTH_REQUIRED):
            return agent
    return None


async def ask_help(trip: Trip, call: Call, question: str) -> str:
    facts = trip_facts(trip)
    r = await send(trip, call, HELP, question, data={"trip": facts} if facts else None,
                   new_task=True)
    reply = relay(r) + cited_sources(r)
    pending = _waiting_on(trip)
    if pending:
        reply += f"\n\n(Your {pending} booking is still waiting for your answer.)"
    elif trip.phase == "offer_hotel":
        reply += "\n\nShould I also book a hotel? (yes / no)"
    return reply


def outage_choice(text: str) -> str | None:
    """The answer to "keep and wait, keep only the flight, or cancel?": "wait", "flight",
    "cancel", or None if it isn't clear. A wrong guess could cancel a flight, so anything
    ambiguous is asked again."""
    number = re.fullmatch(r"\W*(?:option|number|choice)?\s*([123])\W*", text, re.I)
    if number:
        return ("wait", "flight", "cancel")[int(number[1]) - 1]
    if ex.is_retry(text):
        return "wait"
    if ex.is_question(text) or re.search(r"\b(not|never)\b|n['\u2019]t\b", text, re.I):
        return None
    found = [choice for choice, words in (
        ("wait", r"\bwait\b"),
        ("flight", r"\b(?:only|just)\b.*\bflight\b|\bflight only\b|\b(?:no|without)\b.*\bhotel\b"),
        ("cancel", r"\bcancel\b(?!.*\bhotel\b)")) if re.search(words, text, re.I)]
    return found[0] if len(found) == 1 else None


def adopt(trip: Trip, answered: bool) -> None:
    """Prepare a trip that Claude has led so far for the rules. ``answered``: agents have
    already dealt with the traveller's latest message."""
    said = [m["content"] for m in trip.history if m["role"] == "user"
            and isinstance(m["content"], str) and not m["content"].startswith("[From ")]
    trip.user_texts = said if answered else said[:-1]
    if trip.want_hotel is None and any(ex.mentions_hotel(t) for t in trip.user_texts):
        trip.want_hotel = True
    hotel = trip.refs.get("hotel")
    trip.phase = ("flight" if "flight" not in trip.bookings else
                  "done" if "hotel" in trip.bookings else
                  "hotel" if hotel and not hotel.state.is_terminal else "offer_hotel")


async def cancel_bookings(trip: Trip, call: Call, codes: list[str]) -> str:
    """Cancel confirmed bookings by confirmation code (FL... = flight, HT... = hotel)."""
    lines = []
    for code in codes:
        agent = "flight" if code.startswith("FL") else "hotel"
        r = await send(trip, call, agent, f"Cancel booking {code}",
                       data={"action": CANCEL_ACTION, "confirmation": code}, new_task=True)
        lines.append(relay(r))
    if trip.phase == "offer_hotel" and "flight" not in trip.bookings:
        trip.phase = "done"        # nothing left to add a hotel to
    return "\n".join(lines) + "\n\n" + summary(trip)


# ------------------------------------------------------------------ rule-based turn
async def mock_turn(trip: Trip, text: str, call: Call, help_desk: bool = False,
                    early: EarlySearch | None = None) -> str:
    """One user turn of the rule-based orchestrator.

    ``help_desk``: route general travel questions to the Help Desk Agent (RAG) and accept
    "cancel <confirmation code>". Off by default so workflows started before these
    features replay unchanged (the Temporal workflow turns it on behind a patch).
    ``early``: search hotels in the background once all the facts are known."""
    trip.user_texts.append(text)
    if ex.mentions_hotel(text) and trip.want_hotel is None and not ex.is_no(text) \
            and not (help_desk and ex.is_question(text)):
        trip.want_hotel = True

    codes = ex.confirmation_codes(text)
    if help_desk and codes and ex.wants_cancel(text):
        return await cancel_bookings(trip, call, codes)

    mid_booking = _waiting_on(trip) is not None
    if help_desk and ex.is_help_question(text, mid_booking=mid_booking):
        trip.user_texts.pop()      # a question is not a booking detail
        return await ask_help(trip, call, text)

    if trip.phase == "done":
        return "Your trip is all set!\n" + summary(trip)

    if trip.phase == "flight":
        if early and trip.want_hotel:
            facts = early_hotel_facts(trip.user_texts, early.today())
            if facts:
                early.start(facts)
        return await after_reply(trip, await send(trip, call, "flight", text), call, early)

    if trip.phase == "offer_hotel":
        if ex.is_no(text):
            trip.phase = "done"
            return "No problem - no hotel.\n" + summary(trip)
        if ex.is_yes(text) or ex.mentions_hotel(text):
            trip.want_hotel = True
            return await _start_hotel(trip, call, early)
        return "Should I book a hotel too? (yes / no)"

    # phase == "hotel"
    return await after_reply(trip, await send(trip, call, "hotel", text), call)


async def after_reply(trip: Trip, r: RemoteReply, call: Call,
                      early: EarlySearch | None = None) -> str:
    """What to tell the traveller, and do next, after a booking agent's (recorded) reply."""
    if r.agent == "hotel":
        if r.task_state.is_terminal:
            trip.phase = "done"
            return relay(r) + "\n\n" + summary(trip)
        return relay(r)
    if r.unavailable:
        return relay(r)
    if r.task_state == TaskState.COMPLETED:
        head = relay(r)
        if trip.want_hotel:
            return head + "\n" + await _start_hotel(trip, call, early)
        trip.phase = "offer_hotel"
        return head + f"\nWould you like me to book a hotel in {trip.bookings['flight']['destination']} as well?"
    if r.task_state in (TaskState.CANCELED, TaskState.FAILED):
        trip.refs.pop("flight", None)
        return relay(r) + "\nTell me when you'd like to try another flight."
    return relay(r)


async def _start_hotel(trip: Trip, call: Call, early: EarlySearch | None = None) -> str:
    trip.phase = "hotel"
    facts = hotel_facts_from_flight(trip.bookings["flight"])
    ref = await early.take() if early else None
    if ref:         # the options are waiting; the agent searches again only if a fact changed
        trip.refs["hotel"] = ref
        return await after_reply(trip, await send(
            trip, call, "hotel", "The flight is booked. Please show the hotel options.",
            data={**_stay(trip.user_texts, early.today()), **facts}), call)
    request = "Please book a hotel for this traveller. What they told me so far: " \
              + " | ".join(trip.user_texts)
    return await after_reply(trip, await send(trip, call, "hotel", request, data=facts,
                                              new_task=True), call)
