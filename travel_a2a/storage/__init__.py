"""Where an agent keeps its state: in memory (default) or in Postgres."""
from __future__ import annotations

import threading
from typing import TYPE_CHECKING

from .base import BookingStore, Storage, StorageError, Turn
from .memory import MemoryBookings, MemoryStorage

if TYPE_CHECKING:
    from ..config import Settings

__all__ = ["BookingStore", "MemoryBookings", "MemoryStorage", "Storage", "StorageError", "Turn",
           "open_storage", "start_following"]


def open_storage(database_url: str | None, agent: str, settings: Settings | None = None) -> Storage:
    """Postgres when a database URL is configured, otherwise a fresh in-memory store. With a
    supplier in ``settings``, that one holds the bookings."""
    if not database_url:
        return MemoryStorage()
    from .postgres import Database, PostgresStorage
    if settings is None or not settings.supplier_url:
        return PostgresStorage(database_url, agent)
    from ..region import Region
    from ..supplier import Supplier
    from .supplied import SuppliedBookings
    db = Database(database_url)
    return PostgresStorage(database_url, agent, SuppliedBookings(
        db, agent, Supplier(settings.supplier_url, settings.region, settings.supplier_key),
        Region(db, settings.region)))


def start_following(bookings: object) -> None:
    """If a supplier holds these bookings, compare with it now and then, in the background."""
    if hasattr(bookings, "follow"):
        threading.Thread(target=bookings.follow, daemon=True).start()
