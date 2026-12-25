"""Bookings that a supplier holds. Our table is a copy of the supplier's records, not the truth.

Every order is written down before it is sent. If the answer is lost, or this process dies, the
next attempt asks the supplier under the same key instead of ordering again.

After a takeover the last seconds are missing from our database, but not at the supplier.
``compare`` brings them back, and the supplier's records win:

* a booking that we don't know is "recovered". If its trip orders the same thing again, it gets
  this booking. If it orders something else, the recovered one is canceled first. If the trip ends
  without it, the bookings check cancels it like any other leftover (docs/SAGAS.md);
* a booking that the supplier has as canceled is canceled here too. If its trip still counts on it,
  the bookings check tells a person.
"""
from __future__ import annotations

import logging
import threading
from typing import Any, Callable, TypeVar

from psycopg.types.json import Json

from ..region import Region, RegionReplaced
from ..supplier import NotInCharge, Supplier
from .postgres import Database, PostgresBookings

log = logging.getLogger(__name__)
T = TypeVar("T")
DAYS = 8.0          # a little more than the bookings check looks at
EVERY = 20.0        # seconds between two comparisons
COLUMNS = "confirmation, status, details"


class SuppliedBookings(PostgresBookings):
    def __init__(self, db: Database, agent: str, supplier: Supplier, region: Region):
        super().__init__(db, agent)
        self._supplier, self._region = supplier, region
        self.compared = False       # nothing may be booked here before the first comparison

    def _in_charge(self, order: Callable[[int], T]) -> T:
        """Give the supplier an order under our region's number."""
        try:
            return order(self._region.number())
        except NotInCharge as e:
            self._region.replaced(e.number)
            raise RegionReplaced(str(e)) from e

    def _keep(self, theirs: dict[str, Any], recovered: bool = False) -> dict[str, Any]:
        """Copy a booking of the supplier into our table, or take it over if it is there."""
        with self._db.connect() as conn:
            conn.execute(
                "INSERT INTO bookings (confirmation, agent, idempotency_key, status, details, trip_id,"
                " recovered) VALUES (%s, %s, %s, %s, %s, %s, %s) ON CONFLICT DO NOTHING",
                (theirs["code"], self._agent, theirs["key"], theirs["status"], Json(theirs["details"]),
                 theirs["trip_id"], recovered))
            row = conn.execute(
                "UPDATE bookings SET recovered = recovered AND %s WHERE agent = %s AND confirmation = %s"
                " RETURNING " + COLUMNS, (recovered, self._agent, theirs["code"])).fetchone()
        return self._booking(row)

    def by_key(self, key: str) -> dict[str, Any] | None:
        with self._db.connect() as conn:
            conn.execute("UPDATE bookings SET recovered = false WHERE agent = %s AND idempotency_key = %s"
                         " AND recovered", (self._agent, key))
            ours = self._by_key(conn, key)
            ordered = ours is None and conn.execute(
                "SELECT 1 FROM supplier_orders WHERE agent = %s AND key = %s", (self._agent, key)).fetchone()
        if not ordered:
            return ours
        theirs = self._supplier.by_key(key)
        return self._keep(theirs) if theirs else None

    def create(self, prefix: str, details: dict[str, Any], key: str | None = None,
               trip_id: str | None = None) -> dict[str, Any]:
        if not key:
            raise ValueError("an order at a supplier needs a key")
        ours = self.by_key(key)
        if ours:
            return ours
        with self._db.connect() as conn:
            recovered = conn.execute(
                f"SELECT {COLUMNS}, idempotency_key FROM bookings WHERE agent = %s AND trip_id = %s"
                " AND recovered AND status = 'confirmed'", (self._agent, trip_id)).fetchall()
        for code, _status, before, old_key in recovered:
            if before == details:       # the trip has already ordered this, before the takeover
                log.warning("trip %s gets its booking %s back", trip_id, code)
                return self._adopt(old_key, key)
            log.warning("trip %s wants something else now, so %s is canceled", trip_id, code)
            self.cancel(code)
        with self._db.connect() as conn:
            conn.execute("INSERT INTO supplier_orders (agent, key) VALUES (%s, %s) ON CONFLICT DO NOTHING",
                         (self._agent, key))
        return self._keep(self._in_charge(
            lambda number: self._supplier.book(key, self._agent, prefix, details, trip_id, number)))

    def _adopt(self, old_key: str, key: str) -> dict[str, Any]:
        """The supplier keeps the old key; ours leads to the same booking from now on."""
        self._region.number()
        with self._db.connect() as conn:
            return self._booking(conn.execute(
                "UPDATE bookings SET recovered = false, idempotency_key = %s"
                " WHERE agent = %s AND idempotency_key = %s RETURNING " + COLUMNS,
                (key, self._agent, old_key)).fetchone())

    def cancel(self, confirmation: str) -> dict[str, Any] | None:
        # the supplier first: if this stops halfway, the caller tries again
        self._in_charge(lambda number: self._supplier.cancel(confirmation, number))
        booking = super().cancel(confirmation)
        with self._db.connect() as conn:    # a comparison may have run between these two
            conn.execute("UPDATE bookings SET conflict = NULL WHERE agent = %s AND confirmation = %s"
                         " AND conflict IS NOT NULL", (self._agent, confirmation))
        return booking

    def compare(self) -> list[str]:
        """Bring our table in line with the supplier's records. Returns what was different."""
        self._region.number()
        theirs, found = self._supplier.bookings(self._agent, DAYS), []
        with self._db.connect() as conn:
            ours = dict(conn.execute("SELECT confirmation, status FROM bookings WHERE agent = %s"
                                     " AND confirmation = ANY(%s)",
                                     (self._agent, [t["code"] for t in theirs])).fetchall())
        for t in theirs:
            code = t["code"]
            if code not in ours:
                if t["status"] == "confirmed":
                    self._keep(t, recovered=True)
                    found.append(f"{code} was missing here")
            elif ours[code] == "confirmed" and t["status"] == "canceled":
                with self._db.connect() as conn:
                    conn.execute("UPDATE bookings SET status = 'canceled', conflict = %s"
                                 " WHERE agent = %s AND confirmation = %s AND status = 'confirmed'",
                                 ("the supplier has it as canceled", self._agent, code))
                found.append(f"{code} is canceled at the supplier")
        for line in found:
            log.warning("comparison with the supplier: %s", line)
        self.compared = True
        return found

    def follow(self, stop: threading.Event | None = None) -> None:
        """Compare now and then, and notice when another region takes over. Runs for ever."""
        stop = stop or threading.Event()
        while not stop.is_set():
            try:
                self._in_charge(self._check_and_compare)
            except Exception as e:      # the database or the supplier is away, or we are replaced
                log.warning("no comparison with the supplier: %s", e)
            stop.wait(EVERY if self.compared else 1)

    def _check_and_compare(self, number: int) -> None:
        account = self._supplier.account()
        if account["number"] > number:
            raise NotInCharge(account["number"])
        self.compare()

    def works(self) -> bool:
        """In charge, and compared: only then may this agent take calls."""
        self._region.number()
        return self.compared

