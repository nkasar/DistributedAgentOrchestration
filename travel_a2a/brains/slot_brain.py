"""Deterministic multi-turn brain: slot filling -> search -> choose -> book.

The same state machine serves the Flight and the Hotel agent; the domain is
described by a :class:`DomainSpec`.
"""
from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Any, Callable

from ..a2a.models import TaskState
from ..permit import ApprovalRequired, BookingPermit, OfferChanged
from .base import BrainResult
from .extractors import parse_choice, wants_cancel

CHOICE = "__choice__"


@dataclass
class Slot:
    name: str
    question: str
    explicit: Callable[[str], Any]          # fires on clear phrasing, any turn
    bare: Callable[[str], Any] | None = None  # fires only when this slot was just asked
    default: Any = None                     # if set, the slot is optional


@dataclass
class DomainSpec:
    noun: str                                   # "flight" / "hotel"
    search_slots: list[Slot]
    booking_slots: list[Slot]
    search: Callable[[dict[str, Any]], list[dict]]
    book: Callable[[dict, dict[str, Any], BookingPermit], dict]     # (offer, slots, permit)
    format_option: Callable[[dict], str]
    format_booking: Callable[[dict], str]
    id_key: str
    label_keys: tuple[str, ...] = ()


@dataclass
class _Session:
    slots: dict[str, Any] = field(default_factory=dict)
    options: list[dict] = field(default_factory=list)
    selected: int | None = None
    pending: str | None = None
    done: bool = False


class SlotFillingBrain:
    def __init__(self, spec: DomainSpec):
        self.spec = spec

    @property
    def _all_slots(self) -> list[Slot]:
        return self.spec.search_slots + self.spec.booking_slots

    def _ask(self, s: _Session, slot: Slot, prefix: str = "") -> BrainResult:
        s.pending = slot.name
        return BrainResult(f"{prefix}{slot.question}", TaskState.INPUT_REQUIRED)

    def _options_text(self, s: _Session) -> str:
        lines = [f"{i + 1}. {self.spec.format_option(o)}" for i, o in enumerate(s.options)]
        return "\n".join(lines)

    # ------------------------------------------------------------------ turn
    def turn(self, session: dict[str, Any], text: str, data: dict[str, Any],
             permit: BookingPermit) -> BrainResult:
        s = _Session(**session)
        result = self._turn(s, text, data, permit)
        session.update(asdict(s))
        return result

    def booked(self, session: dict[str, Any], text: str, reply: str) -> None:
        session["done"] = True

    def declined(self, session: dict[str, Any], reply: str) -> None:
        session.update(selected=None, pending=CHOICE)

    def changed(self, session: dict[str, Any], change: OfferChanged) -> str:
        s = _Session(**session)
        reply = self._changed(s, change)
        session.update(asdict(s))
        return reply

    def _changed(self, s: _Session, change: OfferChanged) -> str:
        """Show the current options again; the traveller has to choose once more."""
        key = self.spec.id_key
        s.options = [o for o in (change.current if o[key] == change.offer[key] else o
                                 for o in s.options) if o]
        s.selected, s.pending = None, CHOICE if s.options else None
        if not s.options:
            return change.describe() + " There are no other options. Try different details?"
        return (f"{change.describe()} These are the options now:\n{self._options_text(s)}\n"
                "Which one would you like?")

    def _turn(self, s: _Session, text: str, data: dict[str, Any],
              permit: BookingPermit) -> BrainResult:
        spec = self.spec
        if s.done:
            return BrainResult("This booking is already complete.", TaskState.COMPLETED)

        if text and wants_cancel(text):
            s.done = True
            return BrainResult(f"Okay, I've canceled this {spec.noun} request.", TaskState.CANCELED)

        # 1) read facts from free text
        search_changed = False
        search_names = {sl.name for sl in spec.search_slots}
        for slot in self._all_slots:
            value = slot.explicit(text) if text else None
            if value is None and text and s.pending == slot.name and slot.bare:
                value = slot.bare(text)
            if value is not None and s.slots.get(slot.name) != value:
                if slot.name in search_names and slot.name in s.slots:
                    search_changed = True
                s.slots[slot.name] = value

        # 2) structured facts from the calling agent win (they come from other agents' results)
        for name, value in (data or {}).items():
            if value is not None and name in {sl.name for sl in self._all_slots}:
                if name in search_names and s.slots.get(name) not in (None, value):
                    search_changed = True
                s.slots[name] = value

        if search_changed and s.options:  # e.g. "actually, make it Dec 16"
            s.options, s.selected = [], None

        # 3) collect missing search criteria
        for slot in spec.search_slots:
            if s.slots.get(slot.name) is None:
                if slot.default is not None:
                    s.slots[slot.name] = slot.default
                else:
                    return self._ask(s, slot)

        # 4) search and present options
        if not s.options:
            try:
                s.options = spec.search(dict(s.slots))
            except ValueError as e:
                s.pending = None
                return BrainResult(f"I couldn't search {spec.noun}s: {e}. Could you correct that?",
                                   TaskState.INPUT_REQUIRED)
            if not s.options:
                return BrainResult(f"No {spec.noun}s match those criteria. Try different details?",
                                   TaskState.INPUT_REQUIRED)
            s.pending = CHOICE
            return BrainResult(
                f"I found these {spec.noun} options:\n{self._options_text(s)}\n"
                f"Which one would you like? (say 1-{len(s.options)} or 'cheapest')",
                TaskState.INPUT_REQUIRED)

        # 5) let the caller choose
        if s.selected is None:
            idx = parse_choice(text, s.options, spec.id_key, label_keys=spec.label_keys)
            if idx is None:
                s.pending = CHOICE
                return BrainResult(
                    f"Please pick one of the options:\n{self._options_text(s)}",
                    TaskState.INPUT_REQUIRED)
            s.selected = idx
            chosen = f"Great choice: {spec.format_option(s.options[idx])}.\n"
        else:
            chosen = ""

        # 6) collect booking details (e.g. the traveller's name)
        for slot in spec.booking_slots:
            if s.slots.get(slot.name) is None:
                return self._ask(s, slot, prefix=chosen)

        # 7) book
        try:
            booking = spec.book(s.options[s.selected], dict(s.slots), permit)
        except ApprovalRequired as e:
            return BrainResult("", TaskState.INPUT_REQUIRED, approval=e)
        except OfferChanged as e:
            return BrainResult(self._changed(s, e), TaskState.INPUT_REQUIRED)
        except ValueError as e:
            return BrainResult(f"Booking failed: {e}", TaskState.FAILED)
        s.done, s.pending = True, None
        return BrainResult(spec.format_booking(booking), TaskState.COMPLETED, booking=booking)
