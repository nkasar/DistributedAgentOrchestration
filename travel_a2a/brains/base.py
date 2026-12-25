from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Protocol

from ..a2a.models import TaskState
from ..permit import ApprovalRequired, BookingPermit, OfferChanged


@dataclass
class BrainResult:
    """What a brain decided to do with one turn."""
    text: str
    state: TaskState
    booking: dict[str, Any] | None = None  # set when a booking was created this turn
    approval: ApprovalRequired | None = None    # set when a person has to approve it first
    usage: dict[str, Any] | None = None    # tokens and cost of the model calls


class Brain(Protocol):
    """Decides what to say. A brain is stateless: everything it wants to remember goes into
    ``session``, a JSON-compatible dict that the server saves together with the task."""

    def turn(self, session: dict[str, Any], text: str, data: dict[str, Any],
             permit: BookingPermit) -> BrainResult:
        """One turn. Bookings go through ``permit``, which can refuse them."""

    def booked(self, session: dict[str, Any], text: str, reply: str) -> None:
        """Note a booking made outside ``turn``: approved by a person, or found after a crash."""

    def changed(self, session: dict[str, Any], change: OfferChanged) -> str:
        """The chosen offer changed before it was booked. Returns what to tell the traveller."""

    def declined(self, session: dict[str, Any], reply: str) -> None:
        """Note that a person did not approve the chosen offer."""
