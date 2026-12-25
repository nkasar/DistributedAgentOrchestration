"""Prices and availability can change between a search and the booking."""
from __future__ import annotations

from typing import Any

from ..permit import OfferChanged
from ..storage import BookingStore


class Market:
    """What a made-up supplier offers right now. Nothing changes unless a test or a demo sets
    ``changes``: ``{offer id: price factor}``, or ``None`` instead of a factor for sold out."""

    def __init__(self, id_key: str, price_keys: tuple[str, ...]):
        self.changes: dict[str, float | None] = {}
        self._id_key, self._price_keys = id_key, price_keys

    def now(self, offer: dict[str, Any]) -> dict[str, Any] | None:
        factor = self.changes.get(offer[self._id_key], 1.0)
        if factor is None:
            return None
        return {**offer, **{k: round(offer[k] * factor, 2) for k in self._price_keys}} \
            if factor != 1.0 else dict(offer)

    def check(self, offer: dict[str, Any]) -> None:
        """Raise OfferChanged unless the offer still stands exactly as it was shown."""
        # an offer that was shown at a changed price is compared with that price
        listed = {**offer, **offer.get("listed", {})}
        listed.pop("listed", None)
        current = self.now(listed)
        if current is None:
            raise OfferChanged(offer, None)
        if current["total_price"] != offer["total_price"]:
            raise OfferChanged(offer, self.shown(listed))

    def shown(self, listed: dict[str, Any]) -> dict[str, Any] | None:
        """The offer as a search returns it; remembers the list price if it differs."""
        current = self.now(listed)
        if current and current["total_price"] != listed["total_price"]:
            current["listed"] = {k: listed[k] for k in self._price_keys}
        return current


def make_booking(store: BookingStore, market: Market, prefix: str, offer: dict[str, Any],
                 details: dict[str, Any], key: str | None, trip_id: str | None) -> dict[str, Any]:
    """Check the offer, then book it. A repeated call finds the first booking by its key, and
    then the price no longer matters."""
    booking = store.by_key(key) if key else None
    if booking is None:
        market.check(offer)
        kept = {k: v for k, v in offer.items() if k != "listed"}
        booking = store.create(prefix, {**kept, **details}, key, trip_id)
    if booking["status"] != "confirmed":    # undone earlier, so this request is over
        raise ValueError(f"booking {booking['confirmation']} of this request was canceled; "
                         "start a new request")
    return booking
