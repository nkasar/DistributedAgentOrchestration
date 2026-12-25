"""Which region is in charge, and the number that proves it (docs/REGIONS.md).

Every takeover raises the number. It is kept in two places: in the database, which travels to the
other region with everything else, and at the supplier, which belongs to neither region. A region
works only while its database names it as the one in charge, and until the supplier has told it
about a higher number. So a region that comes back after a takeover can't change anything.
"""
from __future__ import annotations

from typing import TYPE_CHECKING

from .storage.base import StorageError

if TYPE_CHECKING:
    from .storage.postgres import Database

# Created by db-setup only. "replaced_by" is a number that this region has heard of.
SCHEMA = """
CREATE SCHEMA IF NOT EXISTS region;
CREATE TABLE IF NOT EXISTS region.state (
    only_row    boolean PRIMARY KEY DEFAULT true CHECK (only_row),
    number      integer NOT NULL,
    in_charge   text NOT NULL,
    replaced_by integer,
    since       timestamptz NOT NULL DEFAULT now()
);
"""


class RegionReplaced(StorageError):
    """Another region is in charge. Nothing may be booked or changed here."""


class Region:
    def __init__(self, db: "Database", name: str):
        self._db, self.name = db, name

    def number(self) -> int:
        """The number to act under. Raises RegionReplaced if this region is not in charge."""
        with self._db.connect() as conn:
            number, in_charge, replaced_by = conn.execute(
                "SELECT number, in_charge, replaced_by FROM region.state").fetchone()
        if in_charge != self.name or (replaced_by or 0) > number:
            raise RegionReplaced(f"region {self.name} is not in charge any more")
        return number

    def replaced(self, by: int) -> None:
        """Remember that a higher number exists, so that every service here stops."""
        with self._db.connect() as conn:
            conn.execute("UPDATE region.state SET replaced_by = %s"
                         " WHERE number < %s AND coalesce(replaced_by, 0) < %s", (by, by, by))
