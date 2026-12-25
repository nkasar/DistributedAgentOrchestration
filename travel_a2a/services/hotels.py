"""Mock hotel inventory and booking store (deterministic)."""
from __future__ import annotations

import hashlib
import re
import time
from datetime import date, timedelta

from ..storage import BookingStore, MemoryBookings
from .catalog import normalize_city
from .market import Market, make_booking

HOTEL_NAMES = ["Grand Central Hotel", "Riverside Suites", "The Old Quarter Inn",
               "Skyline Tower Hotel", "Garden View Lodge", "Harbor Light Hotel"]
AREAS = ["City Centre", "Old Town", "Business District", "Waterfront", "Near Airport"]
ANY_AREA = "any"

# How travellers say where they want to stay -> the inventory's area names.
_AREA_WORDS = [
    ("Near Airport", r"(?:near|by|close to|next to|at|around|beside)\s+(?:the\s+)?airport"
                     r"|airport\s+hotel|\bnear\s+airport"),
    ("City Centre", r"city\s+cent(?:re|er)|downtown|town\s+cent(?:re|er)"),
    ("Old Town", r"old\s+town|historic\s+(?:centre|center|district|quarter)|old\s+quarter"),
    ("Business District", r"business\s+district|financial\s+district"),
    ("Waterfront", r"waterfront|seafront|harbou?r\s*side|by\s+the\s+(?:water|sea|river|harbou?r)"),
]


def normalize_area(text: str | None) -> str | None:
    """An area name from free text ("a hotel near the airport" -> "Near Airport"), or None."""
    if not text:
        return None
    for area in AREAS:
        if text.strip().lower() == area.lower():
            return area
    for area, pattern in _AREA_WORDS:
        if re.search(pattern, text, re.I):
            return area
    return None


def _seed(*parts: object) -> int:
    return int(hashlib.sha256("|".join(map(str, parts)).encode()).hexdigest(), 16)


class HotelService:
    def __init__(self, bookings: BookingStore | None = None,
                 delay: float = 0) -> None:
        self.bookings = bookings if bookings is not None else MemoryBookings()
        self.market = Market("hotel_id", ("price_per_night", "total_price"))
        self.delay = delay      # seconds per search, to act like a real supplier

    def search(self, city: str, check_in: str, nights: int, guests: int,
               area: str | None = None) -> list[dict]:
        """Offers sorted by total price. With ``area`` (an area name, or words such as "near
        the airport"), only hotels in that area are returned."""
        c = normalize_city(city)
        if not c:
            raise ValueError(f"unknown city: {city}")
        start = date.fromisoformat(check_in)
        if nights < 1 or nights > 30:
            raise ValueError("nights must be between 1 and 30")
        if guests < 1 or guests > 8:
            raise ValueError("guests must be between 1 and 8")
        wanted = None
        if area and area.strip().lower() != ANY_AREA:
            wanted = normalize_area(area)
            if wanted is None:
                raise ValueError(f"unknown area {area!r}; use one of: {', '.join(AREAS)}")
        rooms = (guests + 1) // 2
        time.sleep(self.delay)

        def offer(hotel_id: str, s: int, price_seed: int, area_name: str) -> dict:
            nightly = 90 + (price_seed % 260)
            return {
                "hotel_id": hotel_id,
                "name": f"{HOTEL_NAMES[s % len(HOTEL_NAMES)]} {c}",
                "city": c,
                "area": area_name,
                "stars": 3 + (s >> 8) % 3,
                "check_in": start.isoformat(),
                "check_out": (start + timedelta(days=nights)).isoformat(),
                "nights": nights,
                "guests": guests,
                "rooms": rooms,
                "price_per_night": nightly * rooms,
                "total_price": nightly * rooms * nights,
            }

        results = [offer(f"H{c[:3].upper()}{i + 1}", _seed(c, i), _seed(c, start, i),
                         AREAS[(_seed(c, i) >> 4) % len(AREAS)]) for i in range(3)]
        if wanted:
            # the mock city has two more hotels in every area, so an area search always
            # finds some; the general results above are kept when they are in that area
            code = "".join(w[0] for w in wanted.split()).upper()          # "NA", "CC", ...
            results = [r for r in results if r["area"] == wanted] + [
                offer(f"H{c[:3].upper()}{code}{k}", _seed(c, wanted, k), _seed(c, start, wanted, k),
                      wanted) for k in (1, 2)]
        results = [r for r in map(self.market.shown, results) if r]
        results.sort(key=lambda r: r["total_price"])
        return results

    def book(self, offer: dict, guest_name: str, key: str | None = None,
             trip_id: str | None = None) -> dict:
        """Book an offer. Repeating the call with the same idempotency ``key`` returns the
        first booking; using the key for a different offer is an error. Raises OfferChanged
        if the price or availability is no longer what the traveller saw."""
        if not guest_name.strip():
            raise ValueError("guest name is required")
        booking = make_booking(self.bookings, self.market, "HT", offer,
                               {"guest_name": guest_name.strip(), "type": "hotel"}, key, trip_id)
        if (booking["hotel_id"], booking["check_in"]) != (offer["hotel_id"], offer["check_in"]):
            raise ValueError(f"this request already has hotel booking {booking['confirmation']}; "
                             "start a new request for another one")
        return booking

    def get(self, confirmation: str) -> dict | None:
        return self.bookings.get(confirmation)

    def cancel(self, confirmation: str) -> dict:
        """Cancel a booking. Idempotent: cancelling twice returns the same result."""
        booking = self.bookings.cancel(confirmation)
        if booking is None:
            raise ValueError(f"no hotel booking {confirmation}")
        return booking
