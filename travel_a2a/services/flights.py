"""Mock airline inventory and booking store (deterministic)."""
from __future__ import annotations

import hashlib
import time
from datetime import date, datetime, timedelta

from ..storage import BookingStore, MemoryBookings
from .catalog import code_for, normalize_city
from .market import Market, make_booking

AIRLINES = ["SkyHigh Air", "BlueJet", "Coastal Airways", "Aurora Airlines"]
CABIN_MULTIPLIER = {"economy": 1.0, "premium": 1.6, "business": 3.2}


def _seed(*parts: object) -> int:
    return int(hashlib.sha256("|".join(map(str, parts)).encode()).hexdigest(), 16)


class FlightService:
    def __init__(self, bookings: BookingStore | None = None,
                 delay: float = 0) -> None:
        self.bookings = bookings if bookings is not None else MemoryBookings()
        self.market = Market("flight_id", ("price_per_person", "total_price"))
        self.delay = delay      # seconds per search, to act like a real supplier

    def search(self, origin: str, destination: str, depart_date: str, passengers: int,
               cabin: str = "economy") -> list[dict]:
        o, d = normalize_city(origin), normalize_city(destination)
        if not o or not d:
            raise ValueError(f"unknown city: {origin if not o else destination}")
        if o == d:
            raise ValueError("origin and destination must differ")
        day = date.fromisoformat(depart_date)
        if passengers < 1 or passengers > 9:
            raise ValueError("passengers must be between 1 and 9")
        cabin = cabin if cabin in CABIN_MULTIPLIER else "economy"

        time.sleep(self.delay)
        results = []
        for i in range(3):
            s = _seed(o, d, day, i)
            dep_h, dep_m = 6 + (s % 15), (s // 15 % 4) * 15
            duration = 120 + (_seed(o, d) % 600) + i * 35
            depart = datetime.combine(day, datetime.min.time()) + timedelta(hours=dep_h, minutes=dep_m)
            arrive = depart + timedelta(minutes=duration)
            fare = round((180 + s % 520) * CABIN_MULTIPLIER[cabin], 2)
            flight_id = f"{AIRLINES[(s >> 8) % len(AIRLINES)][:2].upper()}{100 + s % 900}"
            offer = {
                "flight_id": flight_id,
                "airline": AIRLINES[(s >> 8) % len(AIRLINES)],
                "origin": o, "origin_code": code_for(o),
                "destination": d, "destination_code": code_for(d),
                "depart": depart.isoformat(timespec="minutes"),
                "arrive": arrive.isoformat(timespec="minutes"),
                "stops": i % 2,
                "cabin": cabin,
                "passengers": passengers,
                "price_per_person": fare,
                "total_price": round(fare * passengers, 2),
            }
            results.append(offer)
        results = [r for r in map(self.market.shown, results) if r]
        results.sort(key=lambda r: r["total_price"])
        return results

    def book(self, offer: dict, passenger_name: str, key: str | None = None,
             trip_id: str | None = None) -> dict:
        """Book an offer. Repeating the call with the same idempotency ``key`` returns the
        first booking; using the key for a different offer is an error. Raises OfferChanged
        if the price or availability is no longer what the traveller saw."""
        if not passenger_name.strip():
            raise ValueError("passenger name is required")
        booking = make_booking(self.bookings, self.market, "FL", offer,
                               {"passenger_name": passenger_name.strip(), "type": "flight"}, key, trip_id)
        if (booking["flight_id"], booking["depart"]) != (offer["flight_id"], offer["depart"]):
            raise ValueError(f"this request already has flight booking {booking['confirmation']}; "
                             "start a new request for another one")
        return booking

    def get(self, confirmation: str) -> dict | None:
        return self.bookings.get(confirmation)

    def cancel(self, confirmation: str) -> dict:
        """Cancel a booking. Idempotent: cancelling twice returns the same result."""
        booking = self.bookings.cancel(confirmation)
        if booking is None:
            raise ValueError(f"no flight booking {confirmation}")
        return booking
