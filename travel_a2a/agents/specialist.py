"""Shared plumbing for the Flight and Hotel agents."""
from __future__ import annotations

import copy
import uuid
from typing import TYPE_CHECKING, Any, Callable

from ..a2a import AgentCard, AgentSkill, BaseAgent, Message, Task, TaskState
from ..auth import APPROVE, CANCEL, Caller
from ..brains.base import Brain
from ..brains.extractors import wants_cancel
from ..permit import BookingPermit, OfferChanged
from ..storage import BookingStore, Storage

if TYPE_CHECKING:
    from ..storage import Turn

CANCEL_ACTION = "cancel_booking"
DECIDE_ACTION = "decide_booking"     # {request_id, approved, by}: sent by the workflow only


def cancel_skill(noun: str) -> AgentSkill:
    return AgentSkill(
        id=CANCEL_ACTION, name=f"Cancel a {noun} booking",
        tags=["travel", noun, "cancellation"], input_modes=["application/json"],
        description=f"Send data {{\"action\": \"{CANCEL_ACTION}\", \"confirmation\": \"<code>\"}} "
                    f"to cancel a {noun} booking. Idempotent.",
        examples=[f"{{\"action\": \"{CANCEL_ACTION}\", \"confirmation\": \"XX123ABC\"}}"])


class SpecialistAgent(BaseAgent):
    """An A2A agent whose conversation is driven by a brain.

    Each task makes at most one booking, under the idempotency key ``{task id}:book``.
    If the process died after booking but before saving the turn, the retry finds the
    booking by that key and reports it instead of asking the brain again.

    Mock brains keep state per task (one booking per task); Claude brains keep
    history per context so the model remembers earlier tasks in the same
    conversation. A structured ``cancel_booking`` request bypasses the brain:
    it is a machine-to-machine call (used for saga compensation).
    """

    artifact_name = "booking"

    def __init__(self, card: AgentCard, brain: Brain, key_by: str = "task",
                 *, bookings: BookingStore, booker: Callable[..., dict],
                 canceller: Callable[[str], dict], describe: Callable[[dict[str, Any]], str],
                 describe_offer: Callable[[dict[str, Any]], str], approval_over: float = 0,
                 storage: Storage | None = None):
        self.card = copy.deepcopy(card)  # each instance owns its card (url is set when served)
        self.brain = brain
        self.key_by = key_by
        self.bookings = bookings
        self.booker = booker
        self.canceller = canceller
        self.describe = describe
        self.describe_offer = describe_offer
        self.approval_over = approval_over
        self.storage = storage

    @staticmethod
    def booking_key(task: Task) -> str:
        return f"{task.id}:book"

    @staticmethod
    def _trip_id(message: Message) -> str | None:
        trip_id = (message.metadata or {}).get("tripId")
        return str(trip_id)[:200] if trip_id else None

    def process(self, task: Task, message: Message, turn: Turn) -> None:
        action = message.data.get("action")
        if action == CANCEL_ACTION:
            self._cancel_booking(task, str(message.data.get("confirmation", "")), turn.caller)
            return
        session = turn.session(task.id if self.key_by == "task" else task.context_id)
        booking = self.bookings.by_key(self.booking_key(task))
        if booking and booking["status"] == "confirmed":    # an earlier attempt was cut short
            self._booked(task, session, message.text, booking)
            return
        waiting = turn.session(f"{task.id}:approval")   # {} or the request a person must decide
        if action == DECIDE_ACTION:
            self._decide(task, session, waiting, message, turn.caller)
        elif waiting and wants_cancel(message.text):
            waiting.clear()
            self.respond(task, "Okay, I've canceled this request.", TaskState.CANCELED)
        elif waiting:
            self._ask_for_approval(task, waiting)
        else:
            self._brain_turn(task, session, waiting, message, turn.caller)

    def _brain_turn(self, task: Task, session: dict, waiting: dict, message: Message,
                    caller: Caller) -> None:
        permit = BookingPermit(self.booking_key(task), caller, self.approval_over,
                               self._trip_id(message))
        result = self.brain.turn(session, message.text, message.data, permit)
        if result.approval:
            waiting.update(request_id=uuid.uuid4().hex[:12], offer=result.approval.offer,
                           name=result.approval.name)
            self._ask_for_approval(task, waiting)
        else:
            self.respond(task, result.text, result.state)
            if result.booking:
                self.add_artifact(task, self.artifact_name, result.booking)
        if result.usage and result.usage["tokens"]:
            task.status.message.metadata = {"usage": result.usage}

    # ------------------------------------------------------------- approval
    def _ask_for_approval(self, task: Task, waiting: dict) -> None:
        offer = waiting["offer"]
        self.respond(
            task, f"This booking costs ${offer['total_price']:.2f}, so a person has to approve it "
                  f"first: {self.describe_offer(offer)}. I'll book it as soon as it is approved.",
            TaskState.INPUT_REQUIRED,
            data={"approval_required": {"request_id": waiting["request_id"],
                                        "amount": offer["total_price"],
                                        "description": self.describe_offer(offer)}})

    def _decide(self, task: Task, session: dict, waiting: dict, message: Message,
                caller: Caller) -> None:
        """A person's decision. It books exactly the offer they saw; no model is involved."""
        if not caller.may(APPROVE):
            self.respond(task, "This caller is not allowed to pass on approvals.",
                         TaskState.INPUT_REQUIRED)
        elif not waiting or waiting["request_id"] != message.data.get("request_id"):
            self.respond(task, "There is no such request waiting for approval.",
                         TaskState.INPUT_REQUIRED)
        elif message.data.get("approved") is True:
            offer, name = waiting["offer"], waiting["name"]
            try:
                booking = self.booker(offer, name, self.booking_key(task), self._trip_id(message))
            except OfferChanged as e:       # the approval was for the old price
                waiting.clear()
                self.respond(task, self.brain.changed(session, e), TaskState.INPUT_REQUIRED)
                return
            waiting.clear()
            self._booked(task, session, message.text, booking)
        else:
            waiting.clear()
            reply = "That booking was not approved. Which other option would you like?"
            self.brain.declined(session, reply)
            self.respond(task, reply, TaskState.INPUT_REQUIRED)

    def _booked(self, task: Task, session: dict, text: str, booking: dict) -> None:
        reply = self.describe(booking)
        self.brain.booked(session, text, reply)
        self.respond(task, reply, TaskState.COMPLETED)
        self.add_artifact(task, self.artifact_name, booking)

    # ---------------------------------------------------------- cancellation
    def on_settle(self, task: Task, turn: Turn) -> bool:
        booking = self.bookings.by_key(self.booking_key(task))
        if not booking or booking["status"] != "confirmed" or task.state.is_terminal:
            return False
        self._booked(task, turn.session(task.id if self.key_by == "task" else task.context_id),
                     "", booking)
        return True

    def on_cancel(self, task: Task) -> None:
        booking = self.bookings.by_key(self.booking_key(task))
        if booking:         # made by an attempt that died before it could report the booking
            self.canceller(booking["confirmation"])

    def _cancel_booking(self, task: Task, confirmation: str, caller: Caller) -> None:
        if not caller.may(CANCEL):
            self.respond(task, "This caller is not allowed to cancel bookings.", TaskState.FAILED)
            return
        try:
            booking = self.canceller(confirmation)
        except ValueError as e:
            self.respond(task, f"Cannot cancel: {e}", TaskState.FAILED)
            return
        self.respond(task, f"Booking {confirmation} is canceled.", TaskState.COMPLETED)
        self.add_artifact(task, "cancellation", booking)
