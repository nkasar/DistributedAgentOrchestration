"""Append-only log of what happened in each trip: chat, A2A traffic, model calls, decisions.

It serves two purposes: an audit trail, and the chat history the web page shows after a
reload or a restart of the web server. A trigger refuses UPDATE and DELETE.

The log holds what travellers and agents wrote, so treat it as personal data.
"""
from __future__ import annotations

import asyncio
import logging
import threading
import time
from typing import Any

from .events import EventHub, EventSink
from .storage import StorageError

log = logging.getLogger(__name__)

SCHEMA = """
CREATE TABLE IF NOT EXISTS trip_events (
    id         bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    trip_id    text NOT NULL,
    type       text NOT NULL,
    body       json NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS trip_events_trip ON trip_events (trip_id, id);
CREATE OR REPLACE FUNCTION trip_events_append_only() RETURNS trigger LANGUAGE plpgsql AS
$$ BEGIN RAISE EXCEPTION 'trip_events is append-only'; END $$;
CREATE OR REPLACE TRIGGER trip_events_append_only BEFORE UPDATE OR DELETE ON trip_events
    FOR EACH ROW EXECUTE FUNCTION trip_events_append_only();
"""
NOT_LOGGED = {"llm_start", "llm_delta"}     # live display only; the reply has the full text
PAUSE_AFTER_ERROR = 10.0


class EventLog:
    def __init__(self, database_url: str):
        from .storage.postgres import Database
        self._db = Database(database_url, SCHEMA)
        self._lock = threading.Lock()
        self._paused_until = 0.0

    def append(self, trip_id: str, event: dict[str, Any]) -> bool:
        """Best effort: a trip must not fail because its log is unavailable. After an error,
        events are dropped for a few seconds rather than making every call wait."""
        from psycopg.types.json import Json
        if time.monotonic() < self._paused_until:
            return False
        try:
            with self._db.connect() as conn:
                conn.execute("INSERT INTO trip_events (trip_id, type, body) VALUES (%s, %s, %s)",
                             (trip_id, event["type"], Json(event)))
            return True
        except StorageError as e:
            with self._lock:
                self._paused_until = time.monotonic() + PAUSE_AFTER_ERROR
            log.warning("event log unavailable, events are being dropped: %s", e)
            return False

    def history(self, trip_id: str, limit: int = 1000) -> list[dict[str, Any]]:
        """The latest ``limit`` events, oldest first."""
        with self._db.connect() as conn:
            rows = conn.execute("SELECT body FROM trip_events WHERE trip_id = %s"
                                " ORDER BY id DESC LIMIT %s", (trip_id, limit)).fetchall()
        return [r[0] for r in reversed(rows)]

    def recent(self, trip_ids: list[str], seconds: float) -> list[tuple[str, dict[str, Any]]]:
        """(trip id, event) of the last ``seconds``, oldest first."""
        with self._db.connect() as conn:
            return conn.execute(
                "SELECT trip_id, body FROM trip_events WHERE trip_id = ANY(%s)"
                " AND created_at > now() - make_interval(secs => %s) ORDER BY id",
                (trip_ids, seconds)).fetchall()


async def follow(event_log: EventLog, hub: EventHub, every: float = 1.0) -> None:
    """Shows the events of the other web copies to the pages open here. It looks back a few
    seconds more than needed, because events don't always appear in the order of their ids;
    the hub drops the ones it has."""
    since = time.monotonic()
    while True:
        await asyncio.sleep(every)
        trips, began = hub.watched(), time.monotonic()
        if trips:
            try:
                found = await asyncio.to_thread(event_log.recent, trips, began - since + 5)
            except StorageError:
                continue        # the next look goes back further
            for trip_id, event in found:
                hub.emit(trip_id, event)
        since = began


class LoggingSink:
    """Passes events on and appends the lasting ones to the log."""

    def __init__(self, sink: EventSink, event_log: EventLog):
        self._sink, self._log = sink, event_log

    def emit(self, trip_id: str, event: dict[str, Any]) -> bool:
        """False if an event that belongs in the log didn't get there."""
        self._sink.emit(trip_id, event)
        if event.get("transient") or event["type"] in NOT_LOGGED:
            return True
        return self._log.append(trip_id, event)


def with_log(sink: EventSink, database_url: str) -> EventSink:
    return LoggingSink(sink, EventLog(database_url)) if database_url else sink
