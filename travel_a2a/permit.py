"""The gate in front of every booking, whichever brain asks for it."""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Callable

from .auth import BOOK, Caller


class ApprovalRequired(Exception):
    """The booking is above the limit: a person has to approve exactly this offer."""

    def __init__(self, offer: dict[str, Any], name: str):
        super().__init__("approval required")
        self.offer, self.name = offer, name


class OfferChanged(Exception):
    """The price changed, or it sold out (``current`` is None). Only the traveller can say
    whether the new offer is fine, so nothing was booked."""

    def __init__(self, offer: dict[str, Any], current: dict[str, Any] | None):
        super().__init__("offer changed")
        self.offer, self.current = offer, current

    def describe(self) -> str:
        name = self.offer.get("name") or f"{self.offer.get('airline')} {self.offer.get('flight_id')}"
        if self.current is None:
            return f"{name} has just sold out, so I haven't booked anything."
        return (f"The price of {name} has changed from ${self.offer['total_price']:.2f} to "
                f"${self.current['total_price']:.2f}, so I haven't booked anything yet.")


@dataclass
class BookingPermit:
    key: str                # idempotency key, derived from the task, never from the model
    caller: Caller
    limit: float = 0        # total price that needs no approval; 0 = no limit
    trip_id: str | None = None      # stored with the booking, so it can be traced to its trip

    def book(self, make: Callable[..., dict], offer: dict[str, Any], name: str) -> dict:
        if not self.caller.may(BOOK):
            raise ValueError("this caller is not allowed to make bookings")
        if self.limit and offer["total_price"] > self.limit:
            raise ApprovalRequired(offer, name)
        return make(offer, name, self.key, self.trip_id)
