"""TripWorkflow: a durable, multi-turn trip booking with saga compensation.

One workflow execution = one traveller session (workflow id = trip id).

* **Updates** carry the conversation: ``chat(text) -> reply`` runs one turn of
  the shared rule-based orchestrator (``trip_logic.mock_turn``) and returns the
  reply to the caller. ``cancel_trip()`` rolls everything back.
* **Activities** do all A2A calls, with retries and timeouts.
* **Query** ``status()`` shows where the trip is without changing it.
* **Timer**: if the traveller goes quiet for ``idle_timeout_seconds``, the trip
  expires. Open remote tasks are closed and, for an all-or-nothing trip, a
  booked flight without its hotel is canceled.
* **Saga**: if the hotel step fails after the flight was booked (and the
  traveller wanted both), the flight is canceled through the Flight Agent. What can't be
  undone at once is retried in the background for up to ``rollback_timeout_seconds``.
* **Outages**: if the hotel agent is down after the flight was booked, the traveller chooses:
  wait, keep only the flight, or cancel. While they wait, the workflow watches the agent and
  goes on by itself. If Claude is down, the rule-based orchestrator takes over.
* **Lost replies**: "no answer" is not "failed". Before anything else is sent to that agent,
  and at the end of the trip, the workflow finds out what the lost message did.

Outcomes: ``open`` -> [``compensating`` ->] ``completed`` | ``compensated`` | ``canceled`` |
``expired``, or ``needs_attention``: something could not be undone. The trip then waits for a
person, who lets it try again or closes it by hand (``repair``; outcome ``closed``).

State lives in Temporal's event history, so the conversation survives worker
crashes and restarts: a new worker replays the history and carries on.
"""
from __future__ import annotations

import asyncio
import json
from dataclasses import asdict, dataclass, field, replace
from datetime import date, datetime, timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError, ApplicationError

with workflow.unsafe.imports_passed_through():
    from ..a2a.models import TaskState
    from ..agents import trip_logic as tl
    from ..agents.orchestrator_prompt import validate_tool_args
    from ..agents.trip_logic import RemoteReply, Trip
    from ..brains.extractors import find_cities, is_help_question, is_retry
    from .. import usage
    from ..agents.specialist import DECIDE_ACTION
    from .activities import (AGENT_DOWN, CLAUDE, LANES, LLM_REQUEST_INVALID, NOT_AUTHORIZED, REMOTE_TASK_LOST, UNKNOWN_AGENT,
                             Audit, CancelBookingRequest, CancelTaskRequest, LlmRequest, LostMessage, Notice,
                             SendRequest, Settled, TravelActivities, UndoRequest)

TASK_QUEUE = "travel-a2a"

# Time budgets: one attempt, and all of them together. How long a normal message to a booking
# agent may take is up to the trip (TripParams.call_timeout_seconds).
HELP_TIMEOUT, HELP_TOTAL = timedelta(seconds=30), timedelta(seconds=40)
LLM_TIMEOUT, LLM_TOTAL = timedelta(minutes=3), timedelta(minutes=4)     # then the rules take over
UNDO_TIMEOUT = timedelta(minutes=1)
HEARTBEAT_TIMEOUT = timedelta(seconds=15)  # a silent worker is replaced after this long
RETRY = RetryPolicy(initial_interval=timedelta(seconds=1), backoff_coefficient=2.0,
                    maximum_interval=timedelta(seconds=30), maximum_attempts=6,
                    non_retryable_error_types=[REMOTE_TASK_LOST, UNKNOWN_AGENT, LLM_REQUEST_INVALID,
                                               NOT_AUTHORIZED])
# The early hotel search is only a head start, so it gives up soon: the normal search follows.
EARLY_RETRY = replace(RETRY, maximum_attempts=2)
HELP_ATTEMPTS = 2       # a question isn't worth a long wait
LLM_RETRY = replace(RETRY, maximum_attempts=5)
# Watching an agent that is down, for a traveller who wants to wait for it.
WATCH_RETRY = replace(RETRY, initial_interval=timedelta(seconds=3), maximum_attempts=0)
WATCH_PAUSE = 10        # seconds, if it answers but the booking still doesn't work
# Settling and undoing: a few quick tries while the traveller waits, then patiently.
QUICK_TIMEOUT, QUICK_TOTAL = timedelta(seconds=8), timedelta(seconds=15)
QUICK_RETRY = replace(RETRY, maximum_attempts=3)
PATIENT_RETRY = replace(RETRY, initial_interval=timedelta(seconds=2), maximum_attempts=0,
                        maximum_interval=timedelta(minutes=10))
# After these errors it is certain that the message was not processed.
NOT_PROCESSED = {REMOTE_TASK_LOST, UNKNOWN_AGENT, NOT_AUTHORIZED, AGENT_DOWN}
AGENT_NAMES = {"flight": "Flight Agent", "hotel": "Hotel Agent", "help": "Help Desk Agent"}
HELP_DESK_PATCH = "help-desk-v1"
DEGRADE_PATCH = "choices-v1"
REPAIR_PATCH = "repair-v1"
UNDO_PATCH = "durable-undo-v1"     # older trips keep the steps that their history shows
ATTENTION = "attention"     # memo of a trip that is being undone, see _mark
MAX_LLM_STEPS = 12
REMEMBERED_REPLIES = 5


@dataclass
class TripParams:
    idle_timeout_seconds: int = 30 * 60
    all_or_nothing: bool = True     # flight + hotel requested -> both or neither
    orchestrator: str = "rules"     # "rules" (deterministic) | "claude" (LLM via activity)
    max_turns_per_run: int = 25     # continue-as-new after this many turns (keeps history small)
    snapshot: dict | None = None    # state carried over from the previous run
    help_desk: bool = True          # route travel questions to the Help Desk Agent (RAG)
    # limits for the whole trip; 0 = none
    max_tokens: int = 0
    max_cost_usd: float = 0
    max_trip_seconds: int = 0
    approval_timeout_seconds: int = 3 * 24 * 3600   # how long a booking may wait for approval
    rollback_timeout_seconds: int = 24 * 3600       # keep trying to undo for this long
    hold_seconds: int = 2 * 3600    # how long a flight may wait for the hotel agent; 0 = cancel at once
    call_timeout_seconds: int = 15  # one attempt; all of them get twice that plus 15 s
    call_attempts: int = 6          # tries per agent call before the traveller hears about it
    parallel_search: bool = False   # search hotels while the flight search runs (rules only)


@dataclass
class Decision:
    request_id: str
    approved: bool
    by: str                         # who decided; the caller has authenticated them


@dataclass
class Repair:
    action: str                     # "retry": try to undo it now | "close": a person has done it
    by: str                         # who decided; the caller vouches for it
    note: str = ""                  # what the person did; needed to close


@dataclass
class TripResult:
    outcome: str                    # see the top of this file
    bookings: dict[str, dict] = field(default_factory=dict)
    canceled: dict[str, dict] = field(default_factory=dict)
    summary: str = ""
    notes: list[str] = field(default_factory=list)


def lane(name: str) -> str:
    """Each agent has its own task queue, so that a slow one can only fill its own."""
    return f"{workflow.info().task_queue}-{name}" if name in LANES else workflow.info().task_queue


def _duration(seconds: float) -> str:
    for size, unit in ((3600, "hour"), (60, "minute"), (1, "second")):
        if seconds >= size:
            n = round(seconds / size)
            return f"{n} {unit}{'s' if n != 1 else ''}"
    return "a moment"


def _cause_type(err: ActivityError) -> str | None:
    cause = err.cause
    return cause.type if isinstance(cause, ApplicationError) else None


@workflow.defn
class TripWorkflow:
    @workflow.init
    def __init__(self, params: TripParams) -> None:
        self.params = params
        snap = params.snapshot or {}
        self.trip = tl.trip_from_dict(snap["trip"]) if snap else Trip()
        self.outcome = "open"
        self.notes: list[str] = list(snap.get("notes", []))
        self._turns = int(snap.get("turns", 0))
        self._run_turns = 0           # turns handled by this run (for continue-as-new)
        self.usage = snap.get("usage") or usage.nothing()
        self.pending: dict | None = snap.get("pending")     # booking waiting for a person
        self._pending_changes = 0     # wakes the main loop: a waiting trip has another timeout
        self._started = snap.get("started") or workflow.now().timestamp()
        self._early_task: asyncio.Task | None = None    # background hotel search
        self._early_ref: dict | None = snap.get("early")    # its hotel task, until it is used
        # agent -> the message it never answered (as a dict: it is carried to the next run)
        self._lost: dict[str, dict] = dict(snap.get("lost", {}))
        # agent -> the request that an outage kept from it: {text, data, task_id, context_id}
        self._unsent: dict[str, dict] = dict(snap.get("unsent", {}))
        # The flight is booked and the hotel agent is down: {waiting: bool, until: timestamp}.
        # First the traveller has to choose; if they wait, ``_watch`` runs.
        self._hold: dict | None = snap.get("hold")
        self._watcher: asyncio.Task | None = None
        self._rules_only = bool(snap.get("rules_only"))     # Claude was down: the rules took over
        self._undo: list[UndoRequest] = []      # what the rollback still has to undo
        self._final = ""                        # the outcome once that is done
        self._undo_since: float | None = None   # when the rollback began
        self._repair: Repair | None = None      # what a person wants, until it is taken up
        self._closed_by: Repair | None = None
        self._helped = False
        self._answered: dict[str, str] = dict(snap.get("answered", {}))    # chat id -> reply
        self._lock = asyncio.Lock()   # one turn at a time, in arrival order

    # ------------------------------------------------------------------ main
    @workflow.run
    async def run(self, params: TripParams) -> TripResult:
        if self._hold and self._hold["waiting"]:
            self._start_watching()
        while self.outcome == "open":
            seen = (self._turns, self._pending_changes)
            try:
                await workflow.wait_condition(
                    lambda: self.outcome != "open" or (self._turns, self._pending_changes) != seen,
                    timeout=timedelta(seconds=self._patience()),
                    timeout_summary="traveller idle timeout")
            except asyncio.TimeoutError:
                async with self._lock:
                    if self.outcome == "open" and (
                            self._turns, self._pending_changes) == seen:
                        await self._expire()
            if self.outcome == "open" and self._should_continue_as_new():
                # Long conversations: start a fresh run carrying only the current state,
                # so the event history (and replay time) stays small.
                await workflow.wait_condition(
                    lambda: workflow.all_handlers_finished() and not self._lock.locked()
                    and (self._early_task is None or self._early_task.done()))
                # A message handled during that wait may have ended the trip.
                if self.outcome == "open":
                    if self._watcher:       # the next run starts its own
                        self._watcher.cancel()
                    workflow.continue_as_new(replace(params, snapshot=self._snapshot()))
        if self.outcome == "compensating":
            if workflow.patched(REPAIR_PATCH):
                await self._undo_with_help()
            else:
                await self._finish_undo()
        await workflow.wait_condition(lambda: workflow.all_handlers_finished()
                                      and (self._watcher is None or self._watcher.done()))
        return TripResult(outcome=self.outcome, bookings=dict(self.trip.bookings),
                          canceled=dict(self.trip.canceled), summary=tl.summary(self.trip),
                          notes=list(self.notes))

    # --------------------------------------------------------------- updates
    @workflow.update
    async def chat(self, text: str) -> str:
        """A repeated update id gets the first reply. Temporal does that within one run; the
        saved replies do it after continue-as-new."""
        info = workflow.current_update_info()
        update_id = info.id if info else ""
        async with self._lock:
            if update_id in self._answered:
                return self._answered[update_id]
            reply = await self._chat(text)
            self._answered[update_id] = reply
            for old in list(self._answered)[:-REMEMBERED_REPLIES]:
                del self._answered[old]
            return reply

    async def _chat(self, text: str) -> str:
        self._turns += 1
        self._run_turns += 1
        if self.outcome != "open":
            return self._closed_text() + "\n" + tl.summary(self.trip)
        if self.pending:
            return (f"Your {self.pending['agent']} booking is waiting for approval: "
                    f"{self.pending['description']}. I'll continue as soon as it is decided. "
                    "You can also cancel the trip.")
        if self._hold:
            return await self._held_turn(text)
        limit = self._limit_reached()
        if limit:
            return limit
        if self._claude_leads():
            reply = await self._claude_turn(text)
        else:
            # workflow.patched: trips whose history predates the help desk replay
            # exactly as before; new trips (and new runs) get the new routing.
            help_desk = self.params.help_desk and workflow.patched(HELP_DESK_PATCH)
            reply = await tl.mock_turn(self.trip, text, self._call, help_desk=help_desk,
                                       early=self._early())
        return await self._close_turn(reply)

    async def _close_turn(self, reply: str) -> str:
        if self._hotel_failed_after_flight():
            if ("hotel" in self._unsent and self.params.hold_seconds > 0
                    and workflow.patched(DEGRADE_PATCH)):
                return reply + "\n\n" + self._offer_choice()
            notes = await self._roll_back("compensated")
            doing = "I'm rolling back" if self._undo else "I rolled back"
            reply += (f"\n\nThe hotel could not be booked, so {doing} the trip:\n  "
                      + "\n  ".join(notes))
        elif self.trip.done:        # nothing that the traveller believes failed may stay booked
            notes = await self._roll_back("completed", bookings=False)
            if notes:
                reply += "\n\n" + "\n".join(notes)
        return reply

    def _claude_leads(self) -> bool:
        return self.params.orchestrator == "claude" and not self._rules_only

    # ------------------------------------------- the hotel agent is down: a choice
    def _offer_choice(self) -> str:
        self.trip.phase = "hotel"
        self._set_hold(waiting=False, seconds=self.params.idle_timeout_seconds)
        return self._choice_text()

    def _choice_text(self) -> str:
        return ("The hotel can't be booked at the moment. What would you like?\n"
                "  1. Keep the flight and wait. I'll keep trying for up to "
                f"{_duration(self.params.hold_seconds)} and go on here as soon as it works.\n"
                "  2. Keep only the flight.\n"
                "  3. Cancel everything.\n"
                f"Without an answer in {_duration(self.params.idle_timeout_seconds)}, I'll cancel the flight.")

    def _set_hold(self, waiting: bool, seconds: float) -> None:
        self._hold = {"waiting": waiting, "until": workflow.now().timestamp() + seconds}
        self._pending_changes += 1

    def _drop_hold(self) -> None:
        if self._hold:
            self._hold = None
            self._pending_changes += 1
        if self._watcher and self._watcher is not asyncio.current_task():
            self._watcher.cancel()

    async def _held_turn(self, text: str) -> str:
        choice = tl.outage_choice(text)
        if choice == "cancel":
            notes = await self._roll_back("compensated")
            doing = "I'm canceling" if self._undo else "I canceled"
            return f"{doing} the trip:\n  " + "\n  ".join(notes)
        if choice == "flight":
            self._drop_hold()
            self._unsent.pop("hotel", None)
            self.trip.refs.pop("hotel", None)
            self.trip.want_hotel, self.trip.phase = False, "done"
            return await self._close_turn("OK, you keep the flight, without a hotel.\n"
                                          + tl.summary(self.trip))
        if choice == "wait" and not self._hold["waiting"]:
            self._set_hold(waiting=True, seconds=self.params.hold_seconds)
            self._start_watching()
            return (f"OK, I'm keeping flight {self.trip.bookings['flight']['confirmation']} and "
                    f"trying the hotel for up to {_duration(self.params.hold_seconds)}. I'll go on "
                    "here as soon as it works. If you change your mind, say \"only the flight\" or "
                    "\"cancel everything\".")
        if choice is None and self.params.help_desk and is_help_question(text, mid_booking=True):
            return await tl.ask_help(self.trip, self._call, text) + "\n\n" + self._hold_text()
        return self._hold_text()

    def _hold_text(self) -> str:
        if not self._hold["waiting"]:
            return self._choice_text()
        left = _duration(self._hold["until"] - workflow.now().timestamp())
        return (f"Your flight is booked, and I'm still trying the hotel, for up to {left}. "
                "You can also say \"only the flight\" or \"cancel everything\".")

    def _start_watching(self) -> None:
        if self._watcher is None or self._watcher.done():
            self._watcher = asyncio.create_task(self._watch())

    async def _watch(self) -> None:
        """Go on with the hotel once its agent is back. When the time is up, ``run`` ends it."""
        while self._hold:
            left = max(1.0, self._hold["until"] - workflow.now().timestamp())
            try:
                await workflow.execute_activity_method(
                    TravelActivities.wait_for_agent, "hotel", task_queue=lane("hotel"),
                    start_to_close_timeout=QUICK_TIMEOUT, heartbeat_timeout=HEARTBEAT_TIMEOUT,
                    schedule_to_close_timeout=timedelta(seconds=left), retry_policy=WATCH_RETRY)
            except ActivityError:
                return
            async with self._lock:
                if not self._hold or self.outcome != "open" or await self._resume():
                    return
            await asyncio.sleep(WATCH_PAUSE)

    async def _resume(self) -> bool:
        r = await self._call("hotel", **self._unsent["hotel"], again=True)
        if r.unavailable:
            return False
        self._drop_hold()
        tl.record(self.trip, r)
        note = ("[From the system, not the traveller] The Hotel Agent is back and has answered your "
                f"last request: {r.reply}\nTell the traveller, and go on with what is still to do.")
        if self._claude_leads() and not self._limit_reached():
            reply = await self._claude_turn(note, r)
        else:
            reply = await tl.after_reply(self.trip, r, self._call)
        await self._tell("The Hotel Agent is back.\n" + await self._close_turn(reply))
        return True

    async def _tell(self, text: str) -> None:
        """A message that isn't the answer to one. It is also in the event log."""
        try:
            await workflow.execute_activity_method(
                TravelActivities.notify, Notice(text, str(workflow.uuid4())),
                start_to_close_timeout=timedelta(seconds=10),
                schedule_to_close_timeout=timedelta(seconds=30), retry_policy=QUICK_RETRY)
        except ActivityError as e:
            workflow.logger.warning("could not show a notice: %s", e.cause or e)

    def _closed_text(self) -> str:
        if self.outcome == "compensating":
            return "I'm still undoing this trip:\n  " + "\n  ".join(map(self._undo_text, self._undo))
        if self.outcome == "closed":
            return "This trip is closed. A person has taken care of what was left."
        if self.outcome == "needs_attention":
            return "This trip is closed, but something could not be undone. A person has to look at it."
        return f"This trip is already {self.outcome}."

    @chat.validator
    def _validate_chat(self, text: str) -> None:
        if not text or not text.strip():
            raise ValueError("message must not be empty")
        if len(text) > 2000:
            raise ValueError("message too long")

    @workflow.update
    async def decide(self, decision: Decision) -> str:
        """A person approves or rejects the waiting booking; the trip then goes on."""
        async with self._lock:
            pending = self.pending
            if self.outcome != "open" or not pending or pending["request_id"] != decision.request_id:
                return "That request is no longer waiting for approval."
            self._turns += 1
            verdict, by = "approved" if decision.approved else "rejected", decision.by
            try:
                earlier = self._lost.get(pending["agent"])      # a decision without an answer
                settled = await self._settle(pending["agent"])
                if settled and settled.processed and earlier:   # it counts, not this one
                    r, by = settled.reply, earlier["data"]["by"]
                    verdict = "approved" if earlier["data"]["approved"] else "rejected"
                else:
                    r = await self._send_activity(
                        pending["agent"], f"The booking was {verdict}.",
                        {"action": DECIDE_ACTION, "request_id": decision.request_id,
                         "approved": decision.approved, "by": by}, pending["task_id"], None)
            except ActivityError as e:
                if _cause_type(e) != REMOTE_TASK_LOST:
                    return ("The decision could not be passed on, because the "
                            f"{AGENT_NAMES[pending['agent']]} is unavailable. Please decide again later.")
                self._set_pending(None)
                self.trip.refs.pop(pending["agent"], None)
                return "The booking agent no longer has this request. Please start it again."
            if not r.approval:
                self._set_pending(None)
            self.notes.append(f"{pending['agent']} booking for ${pending['amount']:.2f} "
                              f"{verdict} by {by}.")
            tl.record(self.trip, r)
            if self._claude_leads() and not self._limit_reached():
                reply = await self._claude_turn(
                    f"[From the approval desk, not the traveller] The {pending['agent']} booking "
                    f"was {verdict}. The {r.agent_name} says: {r.reply}\n"
                    "Tell the traveller, and go on with what is still to do.", r)
            elif self._claude_leads():
                reply = tl.relay(r)
                self._finish_claude_trip()
            else:
                reply = await tl.after_reply(self.trip, r, self._call, self._early())
            return await self._close_turn(reply)

    @decide.validator
    def _validate_decide(self, decision: Decision) -> None:
        if not self.pending or self.pending["request_id"] != decision.request_id:
            raise ValueError("no such request is waiting for approval")
        if not decision.by.strip():
            raise ValueError("a decision needs the name of the person who made it")

    @workflow.update
    async def cancel_trip(self) -> str:
        async with self._lock:
            self._turns += 1
            if self.outcome != "open":
                return self._closed_text()
            await self._close_open_tasks()
            self._set_pending(None)
            notes = await self._roll_back("canceled")
            return ("I'm canceling the trip." if self._undo else "Trip canceled.") + ("\n  " + "\n  ".join(notes) if notes else "")

    # ----------------------------------------------------------------- query
    @workflow.query
    def status(self) -> dict:
        return {
            "outcome": self.outcome,
            "phase": self.trip.phase,
            "want_hotel": self.trip.want_hotel,
            "turns": self._turns,
            "remote_tasks": {k: {"task_id": r.task_id, "context_id": r.context_id,
                                 "state": r.state.value} for k, r in self.trip.refs.items()},
            "bookings": {k: b.get("confirmation") for k, b in self.trip.bookings.items()},
            "canceled": {k: b.get("confirmation") for k, b in self.trip.canceled.items()},
            "notes": list(self.notes),
            "pending_approval": self.pending,
            "unanswered": sorted(self._lost),       # agents whose last reply was lost
            "undoing": [self._undo_text(u) for u in self._undo],
            "undoing_since": self._undo_since,
            "usage": dict(self.usage),
            "limits": {"tokens": self.params.max_tokens, "cost_usd": self.params.max_cost_usd,
                       "seconds": self.params.max_trip_seconds},
            "hold": dict(self._hold) if self._hold else None,
            "orchestrator": "claude" if self._claude_leads() else "rules",
            "run_id": workflow.info().run_id,
            "runs_continued": bool(self.params.snapshot),
        }

    # ------------------------------------------------------- continue-as-new
    def _should_continue_as_new(self) -> bool:
        return (self._run_turns >= self.params.max_turns_per_run
                or workflow.info().is_continue_as_new_suggested())

    def _snapshot(self) -> dict:
        return {"trip": tl.trip_to_dict(self.trip), "turns": self._turns, "notes": list(self.notes),
                "usage": self.usage, "pending": self.pending, "started": self._started,
                "early": self._early_ref, "lost": self._lost, "answered": self._answered,
                "unsent": self._unsent, "hold": self._hold, "rules_only": self._rules_only}

    # ----------------------------------------------------- early hotel search
    def _early(self) -> tl.EarlySearch | None:
        return self if self.params.parallel_search else None

    def today(self) -> date:
        return workflow.now().date()

    def start(self, facts: dict) -> None:
        if self._early_task is None and self._early_ref is None:
            self._early_task = asyncio.create_task(self._search_early(facts))

    async def _search_early(self, facts: dict) -> None:
        try:
            r = await self._send_activity("hotel", "Please search hotels. Don't book yet.", facts,
                                          None, None, retry=EARLY_RETRY,
                                          may_book=False)
        except ActivityError as e:
            workflow.logger.warning("early hotel search failed: %s", e)
            return
        if r.task_state == TaskState.INPUT_REQUIRED:
            self._early_ref = {"task_id": r.task_id, "context_id": r.context_id}

    async def take(self) -> tl.RemoteTaskRef | None:
        if self._early_task:
            await self._early_task
        ref, self._early_ref = self._early_ref, None
        return tl.RemoteTaskRef(**ref, state=TaskState.INPUT_REQUIRED) if ref else None

    # ------------------------------------------------------ limits and approval
    def _set_pending(self, pending: dict | None) -> None:
        if pending != self.pending:
            self.pending = pending
            self._pending_changes += 1

    def _seconds_left(self) -> float | None:
        if not self.params.max_trip_seconds:
            return None
        return self._started + self.params.max_trip_seconds - workflow.now().timestamp()

    def _patience(self) -> float:
        """How long to wait for the next message or decision before the trip expires."""
        wait = (max(1.0, self._hold["until"] - workflow.now().timestamp()) if self._hold
                else self.params.approval_timeout_seconds if self.pending
                else self.params.idle_timeout_seconds)
        left = self._seconds_left()
        return wait if left is None else max(1.0, min(wait, left))

    def _limit_reached(self) -> str | None:
        p = self.params
        if p.max_tokens and self.usage["tokens"] >= p.max_tokens:
            what = f"{p.max_tokens} tokens"
        elif p.max_cost_usd and self.usage["cost_usd"] >= p.max_cost_usd:
            what = f"${p.max_cost_usd:.2f} of model costs"
        elif (self._seconds_left() or 1) <= 0:
            what = f"{p.max_trip_seconds} seconds"
        else:
            return None
        return (f"This trip has reached its limit of {what}, so I can't continue it. Your "
                "bookings so far:\n" + tl.summary(self.trip) + "\nYou can cancel the trip or start a new one.")

    # ------------------------------------------------------ Claude orchestrator
    async def _claude_turn(self, text: str, *done: RemoteReply) -> str:
        """One traveller turn with Claude as the orchestrator.

        Every model call is an activity (non-deterministic I/O); the tool calls it
        asks for are A2A activities. The transcript lives in workflow state as
        plain dicts, so it replays exactly after a crash. ``done``: agent replies that the
        text is about."""
        replies = list(done)
        history = self.trip.history
        history.append({"role": "user", "content": text})
        response = None
        for _ in range(MAX_LLM_STEPS):
            limit = self._limit_reached()
            if limit:
                self._finish_claude_trip()
                return limit
            try:
                response = await workflow.execute_activity_method(
                    TravelActivities.llm_turn, LlmRequest(messages=history),
                    start_to_close_timeout=LLM_TIMEOUT, schedule_to_close_timeout=LLM_TOTAL,
                    task_queue=lane(CLAUDE),
                    heartbeat_timeout=HEARTBEAT_TIMEOUT, retry_policy=LLM_RETRY)
            except ActivityError as e:
                if workflow.patched(DEGRADE_PATCH):
                    return await self._rules_take_over(text, replies)
                # The transcript stays valid: the next user turn simply follows this one
                # (consecutive user messages are merged by the API).
                return f"Sorry, I couldn't reach the language model ({e.cause or e})."
            self.usage = usage.add(self.usage, response.usage)
            history.append({"role": "assistant", "content": response.content})
            if response.stop_reason == "refusal":
                return "Sorry, I can't help with that request."
            if response.stop_reason == "pause_turn":
                continue
            if response.stop_reason != "tool_use":
                break
            results = []
            for block in response.content:
                if block.get("type") != "tool_use":
                    continue
                try:
                    agent, message, data, new_task = validate_tool_args(block.get("input") or {},
                                                                        AGENT_NAMES)
                    if agent == "hotel":
                        self.trip.want_hotel = True
                    task_id, context_id = tl.target_for(self.trip, agent, new_task)
                    r = await self._call(agent, message, data, task_id, context_id)
                    tl.record(self.trip, r)
                    replies.append(r)
                    out = {"agent": agent, "task_id": r.task_id, "state": r.state,
                           "reply": r.reply, "artifacts": r.artifacts}
                    results.append({"type": "tool_result", "tool_use_id": block["id"],
                                    "content": json.dumps(out, sort_keys=True)})
                except ValueError as e:
                    results.append({"type": "tool_result", "tool_use_id": block["id"],
                                    "content": f"Error: {e}", "is_error": True})
            history.append({"role": "user", "content": results})
        else:       # still calling tools after the last step
            self._finish_claude_trip()
            return ("Sorry, that took more steps than I'm allowed, so I stopped. Your bookings so "
                    "far:\n" + tl.summary(self.trip) + "\nPlease try again, one request at a time.")
        self._finish_claude_trip()
        return "\n".join(b.get("text", "") for b in response.content
                         if b.get("type") == "text").strip()

    async def _rules_take_over(self, text: str, replies: list[RemoteReply]) -> str:
        """Claude can't be reached. The rules lead this trip from here to its end: Claude would
        not know what happened meanwhile. What agents did in this turn is never repeated."""
        self._rules_only = True
        self.notes.append("Claude was unavailable, so the rule-based orchestrator took over.")
        tl.adopt(self.trip, answered=bool(replies))
        said = ["(My language model is unavailable, so I'm carrying on with simple rules. Please "
                "answer one question at a time.)"]
        if not replies:
            said.append(await tl.mock_turn(self.trip, text, self._call,
                                           help_desk=self.params.help_desk, early=self._early()))
            return "\n".join(said)
        said += [tl.relay(r) for r in replies[:-1]]
        last = replies[-1]
        canceled = bool(last.artifacts) and last.artifacts[-1].get("status") == "canceled"
        said.append(tl.relay(last) + tl.cited_sources(last)
                    if last.agent not in tl.BOOKING_AGENTS or canceled
                    else await tl.after_reply(self.trip, last, self._call))
        return "\n".join(said)

    def _finish_claude_trip(self) -> None:
        if "flight" in self.trip.bookings and "hotel" in self.trip.bookings:
            self.trip.phase = "done"

    # ------------------------------------------------------------- internals
    async def _call(self, agent: str, text: str, data: dict | None, task_id: str | None,
                    context_id: str | None, again: bool = False) -> RemoteReply:
        """trip_logic's transport: one A2A SendMessage, executed as an activity. If the reply
        to the message before it was lost, that one is settled first. ``again``: this is the
        message that failed before, not a new one."""
        action = (data or {}).get("action")
        try:
            lost, unsent = self._lost.get(agent), self._unsent.get(agent)
            if unsent and not lost and not action:
                if is_retry(text):
                    text, data = unsent["text"], unsent["data"]
                    task_id, context_id = unsent["task_id"], unsent["context_id"]
                else:
                    text = self._with_first_request(agent, text, unsent)
            settled = await self._settle(agent)
            if settled and lost:
                r = settled.reply
                booked = r.task_state == TaskState.COMPLETED and r.artifacts \
                    and r.artifacts[-1].get("status") == "confirmed"
                if settled.processed and (booked or r.approval or again or is_retry(text)):
                    self._unsent.pop(agent, None)
                    if not again:
                        r.reply = "(Your last request did go through.) " + r.reply
                    return r
                if not action:
                    if again or is_retry(text):
                        text, data = lost["text"], lost["data"]
                    elif not settled.processed:
                        text = self._with_first_request(agent, text, lost)
                    if r.task_state.is_terminal:        # go on in the same conversation
                        task_id, context_id = None, r.context_id or None
                    else:
                        task_id, context_id = r.task_id, None
            r = await self._send_activity(agent, text, data, task_id, context_id)
            if not action:
                self._unsent.pop(agent, None)
            return r
        except ActivityError as e:
            if _cause_type(e) == REMOTE_TASK_LOST and task_id:
                # The specialist restarted and forgot the task. Start a fresh task in the
                # same context and re-send what we know, so the traveller can continue.
                if agent == "hotel" and "flight" in self.trip.bookings:
                    data = {**tl.hotel_facts_from_flight(self.trip.bookings["flight"]), **(data or {})}
                r = await self._call(agent, text, data, None, context_id, again)  # task_id=None: no loop
                r.reply = f"(The {AGENT_NAMES.get(agent, agent)} restarted, so I reopened the request.) " + r.reply
                return r
            workflow.logger.warning("call to %s failed: %s", agent, e)
            if workflow.patched(DEGRADE_PATCH):
                after_flight = agent == "hotel" and "flight" in self.trip.bookings
                if after_flight and agent in self._lost and not again:
                    # Perhaps only the reply got lost. Ask before the flight is at stake.
                    return await self._call(agent, text, data, task_id, context_id, again=True)
                if agent in tl.BOOKING_AGENTS and not action:
                    self._unsent[agent] = {"text": text, "data": data, "task_id": task_id,
                                           "context_id": context_id}
                return RemoteReply(
                    agent=agent, agent_name=AGENT_NAMES.get(agent, agent), task_id=task_id or "",
                    context_id=context_id or "", state=TaskState.FAILED.value, unavailable=True,
                    reply=self._sorry(agent, action, after_flight))
            return RemoteReply(agent=agent, agent_name=AGENT_NAMES.get(agent, agent),
                               task_id=task_id or "", context_id=context_id or "",
                               state=TaskState.FAILED.value,
                               reply="is unavailable right now, so I can't tell whether your last "
                                     "request went through. I'll find out before anything new is booked."
                               if agent in self._lost else
                               "is unavailable right now, so I did not send your request. Please "
                               "try again in a minute.")

    @staticmethod
    def _with_first_request(agent: str, text: str, kept: dict) -> str:
        """If the request that began the search never arrived, the next message only adds
        details to it, unless it names cities: then it is a new request."""
        if agent == "flight" and not kept["task_id"] and not find_cities(text):
            return f"{kept['text']} | {text}"
        return text

    def _sorry(self, agent: str, action: str | None, after_flight: bool) -> str:
        if agent == tl.HELP:
            return ("is unavailable right now, so I can't answer travel questions. "
                    "Your booking isn't affected.")
        if action:
            return "is unavailable right now, so that didn't work. Please ask again in a minute."
        if after_flight:
            return "is unavailable right now."
        if agent in self._lost:
            return ("is unavailable right now, so I can't tell whether your last request went "
                    "through. I'll find out before anything new is booked. Say \"try again\" in a minute.")
        return ("is unavailable right now, so nothing was booked. I've kept your request: say "
                "\"try again\" in a minute, and I'll go on from here.")

    async def _settle(self, agent: str) -> Settled | None:
        """Find out what the agent's lost message did. None if there is no such message;
        raises ActivityError if the agent still can't be asked."""
        lost = self._lost.get(agent)
        if not lost or not workflow.patched(UNDO_PATCH):
            return None
        settled = await workflow.execute_activity_method(
            TravelActivities.settle_message, LostMessage(**lost), task_queue=lane(agent),
            start_to_close_timeout=QUICK_TIMEOUT, schedule_to_close_timeout=QUICK_TOTAL,
            heartbeat_timeout=HEARTBEAT_TIMEOUT, retry_policy=QUICK_RETRY)
        del self._lost[agent]
        if settled.processed:
            self.usage = usage.add(self.usage, settled.reply.usage)
        if settled.reply.approval:
            self._set_pending({**settled.reply.approval, "agent": agent,
                               "task_id": settled.reply.task_id})
        tl.record(self.trip, settled.reply)
        return settled

    async def _send_activity(self, agent, text, data, task_id, context_id, *,
                             retry=None, may_book=True) -> RemoteReply:
        attempt = timedelta(seconds=self.params.call_timeout_seconds)
        total = 2 * attempt + timedelta(seconds=15)     # room for a worker that dies on the way
        if agent == "help":
            attempt, total = HELP_TIMEOUT, HELP_TOTAL
            retry = replace(RETRY, maximum_attempts=min(HELP_ATTEMPTS, self.params.call_attempts))
        request = SendRequest(agent=agent, text=text, data=data, task_id=task_id,
                              context_id=context_id, message_id=str(workflow.uuid4()))
        try:
            r = await workflow.execute_activity_method(
                TravelActivities.send_to_agent, request, task_queue=lane(agent),
                start_to_close_timeout=attempt, schedule_to_close_timeout=total,
                heartbeat_timeout=HEARTBEAT_TIMEOUT,
                retry_policy=retry or replace(RETRY, maximum_attempts=self.params.call_attempts))
        except ActivityError as e:
            if may_book and agent in tl.BOOKING_AGENTS and _cause_type(e) not in NOT_PROCESSED:
                self._lost[agent] = asdict(request)
            raise
        self.usage = usage.add(self.usage, r.usage)
        if r.approval:
            self._set_pending({**r.approval, "agent": agent, "task_id": r.task_id})
        return r

    def _hotel_failed_after_flight(self) -> bool:
        hotel = self.trip.refs.get("hotel")
        return bool(self.params.all_or_nothing and self.trip.want_hotel
                    and "flight" in self.trip.bookings and hotel is not None
                    and hotel.state == TaskState.FAILED)

    # -------------------------------------------------------------- rollback
    async def _roll_back(self, final: str, *, bookings: bool = True) -> list[str]:
        """End the trip with the outcome ``final``: undo lost messages and, unless told
        otherwise, the bookings, most recent first. What can't be undone at once stays in
        ``self._undo``; the outcome is then "compensating" and ``run`` goes on with it."""
        self._drop_hold()
        self._unsent.clear()
        lost = {a: LostMessage(**m) for a, m in self._lost.items()}
        todo = []
        for agent in ("hotel", "flight"):
            ref, booking = self.trip.refs.get(agent), self.trip.bookings.get(agent)
            if agent in lost:
                todo.append(UndoRequest(agent, "", context_id=lost[agent].context_id, lost=lost[agent]))
            if booking and bookings:
                todo.append(UndoRequest(agent, "", booking["confirmation"],
                                        ref.context_id if ref else None))
        if not todo:
            self.outcome = final
            return []
        if not workflow.patched(UNDO_PATCH):
            notes = await self._compensate() if bookings else []
            self.outcome = final
            return notes
        notes = []
        for request in todo:
            note = await self._undo_one(request, start_to_close_timeout=QUICK_TIMEOUT,
                                        schedule_to_close_timeout=QUICK_TOTAL,
                                        retry_policy=QUICK_RETRY)
            if note is None:
                self._undo.append(request)
            elif note:
                notes.append(note)
        self._lost.clear()
        self.notes.extend(notes)
        self._final = final
        self.outcome = "compensating" if self._undo else final
        return notes + [f"Not done yet: {self._undo_text(u)}. I'll keep trying." for u in self._undo]

    async def _undo_one(self, request: UndoRequest, **how) -> str | None:
        """What was undone ("" if there was nothing to undo), or None if it didn't work."""
        try:
            canceled = await workflow.execute_activity_method(
                TravelActivities.undo, replace(request, message_id=str(workflow.uuid4())),
                task_queue=lane(request.agent), heartbeat_timeout=HEARTBEAT_TIMEOUT, **how)
        except ActivityError as e:
            workflow.logger.warning("could not undo %s: %s", self._undo_text(request), e.cause or e)
            return None
        if not canceled:
            return ""
        code = canceled["confirmation"]
        booking = self.trip.bookings.get(request.agent)
        if booking and booking["confirmation"] == code:
            del self.trip.bookings[request.agent]
        self.trip.canceled[request.agent] = {**canceled, "status": "canceled"}
        return f"Canceled {request.agent} booking {code}."

    async def _finish_undo(self) -> None:
        """Keep undoing for as long as it takes, up to the time limit."""
        async def patiently(request: UndoRequest) -> None:
            note = await self._undo_one(
                replace(request, patient=True), start_to_close_timeout=UNDO_TIMEOUT,
                retry_policy=PATIENT_RETRY,
                schedule_to_close_timeout=timedelta(seconds=self.params.rollback_timeout_seconds))
            if note is None:
                failed.append(request)
                note = f"Could NOT finish: {self._undo_text(request)}. A person has to look at it."
            self._undo.remove(request)
            self.notes.append(note or f"Checked: nothing is left at the {AGENT_NAMES[request.agent]}.")

        failed: list[UndoRequest] = []
        # at the same time: one agent's outage must not hold up the other cancellation
        await asyncio.gather(*(patiently(u) for u in list(self._undo)))
        self.outcome = "needs_attention" if failed else self._final

    async def _undo_with_help(self) -> None:
        """Like ``_finish_undo``, but a person can step in, and when the time is up the trip stays
        open until one does. A memo lets the monitor find such trips without asking each one."""
        self._undo_since = workflow.now().timestamp()
        while self._undo:
            self._mark("undoing")
            self.outcome = "compensating"
            self._repair = None
            until = workflow.now() + timedelta(seconds=self.params.rollback_timeout_seconds)
            await asyncio.gather(*(self._undo_or_repair(u, until) for u in list(self._undo)))
            if self._undo and not self._repair:
                self.notes.append("Could NOT finish: " + "; ".join(map(self._undo_text, self._undo))
                                  + ". A person has to look at it.")
                self.outcome = "needs_attention"
                self._mark("person")
                await workflow.wait_condition(lambda: self._repair is not None)
            if self._repair and self._repair.action == "close":
                self._closed_by, self._undo = self._repair, []
        self.outcome = "closed" if self._closed_by else self._final
        if self._closed_by:
            self.notes.append(f"Closed by hand by {self._closed_by.by}: {self._closed_by.note}")
        if self._helped:        # otherwise the page has followed it, or nobody was told of trouble
            await self._tell(self._closed_text() if self._closed_by else
                             "Everything is undone now.\n" + "\n".join(self.notes[-3:]))

    async def _undo_or_repair(self, request: UndoRequest, until: datetime) -> None:
        """Undo one thing. Ends without success when the time is up or a person steps in."""
        undoing = asyncio.create_task(self._undo_one(
            replace(request, patient=True), start_to_close_timeout=UNDO_TIMEOUT,
            retry_policy=PATIENT_RETRY, schedule_to_close_timeout=until - workflow.now()))
        repair = asyncio.create_task(workflow.wait_condition(lambda: self._repair is not None))
        await workflow.wait([undoing, repair], return_when=asyncio.FIRST_COMPLETED)
        if not undoing.done():      # undoing twice is harmless, so the old try may still finish
            undoing.cancel()
            await workflow.wait([undoing])
            return
        repair.cancel()
        note = undoing.result()
        if note is not None:
            self._undo.remove(request)
            self.notes.append(note or f"Checked: nothing is left at the {AGENT_NAMES[request.agent]}.")

    def _mark(self, needs: str) -> None:
        workflow.upsert_memo({ATTENTION: {
            "needs": needs, "since": self._undo_since,
            "what": [self._undo_text(u) for u in self._undo]}})

    @workflow.update
    async def repair(self, repair: Repair) -> str:
        """For the staff, not for the traveller. Recorded before it has any effect."""
        await workflow.execute_activity_method(
            TravelActivities.audit, Audit(repair.action, repair.by, repair.note, str(workflow.uuid4()),
                                          [self._undo_text(u) for u in self._undo]),
            start_to_close_timeout=timedelta(seconds=10),
            schedule_to_close_timeout=timedelta(minutes=1), retry_policy=RETRY)
        if not self._undo:
            return f"Nothing to do any more: the trip is {self.outcome}."
        self._repair, self._helped = repair, True
        try:
            await workflow.wait_condition(lambda: (not self._undo or self._repair is not repair)
                                          and self.outcome != "compensating",
                                          timeout=timedelta(seconds=20))
        except asyncio.TimeoutError:
            return "Trying again. Not done yet: " + "; ".join(map(self._undo_text, self._undo))
        return f"The trip is {self.outcome}.\n  " + "\n  ".join(self.notes[-3:])

    @repair.validator
    def _validate_repair(self, repair: Repair) -> None:
        if repair.action not in ("retry", "close"):
            raise ValueError("the action must be retry or close")
        if not repair.by.strip():
            raise ValueError("a repair needs the name of the person who makes it")
        if repair.action == "close" and not repair.note.strip():
            raise ValueError("to close a trip by hand, say what was done about its bookings")
        if self._undo_since is None or not self._undo:
            raise ValueError(f"nothing is left to undo; the trip is {self.outcome}")

    @staticmethod
    def _undo_text(u: UndoRequest) -> str:
        return (f"canceling {u.agent} booking {u.confirmation}" if u.confirmation else
                f"making sure that no {u.agent} booking is left at the {AGENT_NAMES[u.agent]}")

    async def _compensate(self) -> list[str]:
        """The rollback of trips that began before UNDO_PATCH. Don't change its steps: they
        are replayed. It can go once no such trip is kept in Temporal."""
        notes = []
        for agent in ("hotel", "flight"):
            booking = self.trip.bookings.get(agent)
            if not booking:
                continue
            ref = self.trip.refs.get(agent)
            try:
                r = await workflow.execute_activity_method(
                    TravelActivities.cancel_booking,
                    CancelBookingRequest(agent=agent, confirmation=booking["confirmation"],
                                         context_id=ref.context_id if ref else None,
                                         message_id=str(workflow.uuid4())),
                    start_to_close_timeout=UNDO_TIMEOUT,
                    heartbeat_timeout=HEARTBEAT_TIMEOUT, retry_policy=RETRY)
                ok = r.task_state == TaskState.COMPLETED
                detail = r.reply
            except ActivityError as e:
                ok, detail = False, str(e)
            if ok:
                self.trip.canceled[agent] = {**booking, "status": "canceled"}
                del self.trip.bookings[agent]
                notes.append(f"Canceled {agent} booking {booking['confirmation']}.")
            else:
                notes.append(f"Could NOT cancel {agent} booking {booking['confirmation']} "
                             f"({detail}) - needs manual follow-up.")
        self.notes.extend(notes)
        return notes

    async def _close_open_tasks(self) -> None:
        unused = await self.take()
        if unused:
            self.trip.refs["hotel"] = unused
        for agent, ref in self.trip.refs.items():
            if ref.state.is_terminal:
                continue
            try:
                await workflow.execute_activity_method(
                    TravelActivities.cancel_remote_task, CancelTaskRequest(agent, ref.task_id),
                    task_queue=lane(agent), start_to_close_timeout=QUICK_TIMEOUT,
                    schedule_to_close_timeout=QUICK_TOTAL, retry_policy=QUICK_RETRY)
            except ActivityError:
                pass  # best effort; the remote task will simply be abandoned
            ref.state = TaskState.CANCELED

    async def _expire(self) -> None:
        held = self._hold
        await self._close_open_tasks()
        half_done = self.trip.want_hotel and "flight" in self.trip.bookings \
            and "hotel" not in self.trip.bookings
        left = self._seconds_left()
        why = (
            "Trip expired: it reached its time limit." if left is not None and left <= 1 else
            "Trip expired: the hotel could not be booked in time." if held and held["waiting"] else
            "Trip expired: nobody decided on the waiting booking." if self.pending else
            "Trip expired after the traveller was idle.")
        self._set_pending(None)
        await self._roll_back("expired", bookings=bool(self.params.all_or_nothing and half_done))
        self.notes.append(why)
        if held:        # they may still be watching
            await self._tell(why + "\n" + "\n".join(self.notes[:-1][-3:] + [
                f"Not done yet: {self._undo_text(u)}. I'll keep trying." for u in self._undo]))
