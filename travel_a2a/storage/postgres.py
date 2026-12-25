"""Postgres storage: any copy of an agent can continue any conversation.

The conversation lock is a session-level advisory lock on a connection of its own, and the
turn is committed *on that same connection*. If the connection drops, the lock is gone and
the commit fails too, so a process that lost its lock can't overwrite newer state.

The lock needs a direct connection or a session-mode pool: PgBouncer in transaction mode
breaks it. Each running turn holds one connection.
"""
from __future__ import annotations

import threading
from contextlib import contextmanager
from typing import Any, Iterator

import psycopg
from psycopg.types.json import Json

from ..a2a.models import Task
from ..auth import LOCAL
from .base import ConversationBusy, StorageError
from .codes import confirmation_code

LOCK_TIMEOUT_MS = 5_000      # less than callers wait, so that they hear why
# Connections per store. A turn uses two (its own and one for the booking), so this must be at
# least twice the number of turns that may run at once (Settings.max_calls).
MAX_CONNECTIONS = 40
CONNECTION_WAIT = 5.0
_SCHEMA_LOCK = 7_310_562_201   # arbitrary: serializes CREATE TABLE between starting agents

# json, not jsonb: Claude's content blocks are kept exactly as they were received.
SCHEMA = """
CREATE TABLE IF NOT EXISTS a2a_tasks (
    agent      text NOT NULL,
    task_id    text NOT NULL,
    context_id text NOT NULL,
    body       json NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (agent, task_id)
);
CREATE INDEX IF NOT EXISTS a2a_tasks_context ON a2a_tasks (agent, context_id);
CREATE TABLE IF NOT EXISTS a2a_messages (
    agent      text NOT NULL,
    message_id text NOT NULL,
    task_id    text NOT NULL,
    processed  boolean NOT NULL DEFAULT false,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (agent, message_id)
);
CREATE TABLE IF NOT EXISTS agent_sessions (
    agent      text NOT NULL,
    key        text NOT NULL,
    body       json NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (agent, key)
);
CREATE TABLE IF NOT EXISTS bookings (
    confirmation    text PRIMARY KEY,
    agent           text NOT NULL,
    idempotency_key text,
    status          text NOT NULL,
    details         json NOT NULL,
    created_at      timestamptz NOT NULL DEFAULT now(),
    UNIQUE (agent, idempotency_key)
);
ALTER TABLE bookings ADD COLUMN IF NOT EXISTS trip_id text;
-- only with a supplier (supplied.py)
ALTER TABLE bookings ADD COLUMN IF NOT EXISTS recovered boolean NOT NULL DEFAULT false;
ALTER TABLE bookings ADD COLUMN IF NOT EXISTS conflict text;
CREATE TABLE IF NOT EXISTS supplier_orders (
    agent      text NOT NULL,
    key        text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (agent, key)
);
"""


class Database:
    """Connections to one database; creates ``schema`` on first use."""

    def __init__(self, url: str, schema: str = SCHEMA):
        self._url, self._schema = url, schema
        self._ready = False
        self._free = threading.BoundedSemaphore(MAX_CONNECTIONS)
        self._guard = threading.Lock()

    def _open(self) -> psycopg.Connection:
        return psycopg.connect(
            self._url, autocommit=True, connect_timeout=5,
            # notice a dead server
            keepalives_idle=30, keepalives_interval=10, keepalives_count=3)

    def _ensure_schema(self) -> None:
        # on first use, not at start-up: an agent may start before its database does
        with self._guard:
            if not self._ready:
                with self._open() as conn, conn.transaction():
                    conn.execute("SELECT pg_advisory_xact_lock(%s)", (_SCHEMA_LOCK,))
                    conn.execute(self._schema)
                self._ready = True

    @contextmanager
    def connect(self) -> Iterator[psycopg.Connection]:
        """A new autocommit connection. Database errors become StorageError."""
        if not self._free.acquire(timeout=CONNECTION_WAIT):
            raise StorageError("too many database connections in use")
        try:
            self._ensure_schema()
            with self._open() as conn:
                yield conn
        except psycopg.Error as e:
            raise StorageError(f"database error: {type(e).__name__}") from e
        finally:
            self._free.release()


KEPT = """
CREATE TABLE IF NOT EXISTS kept_bookings (
    agent        text NOT NULL,
    confirmation text NOT NULL,
    kept_by      text NOT NULL,
    note         text NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (agent, confirmation)
);
"""


def confirmed_bookings(url: str, min_age: float, max_age: float) -> list[tuple]:
    """(agent, confirmation, trip id, age in seconds) of the bookings that stand, for all
    agents. Used by the reconciliation job."""
    # The tables exist already, or it is a view on the tables of all agents (storage/setup.py)
    with Database(url, KEPT).connect() as conn:
        if conn.execute("SELECT to_regclass('bookings')").fetchone()[0] is None:
            return []       # no agent has been used yet
        return conn.execute(
            "SELECT agent, confirmation, trip_id, extract(epoch FROM now() - created_at)::float8"
            " FROM bookings WHERE status = 'confirmed'"
            " AND created_at BETWEEN now() - make_interval(secs => %s)"
            " AND now() - make_interval(secs => %s) AND NOT EXISTS (SELECT FROM kept_bookings k"
            " WHERE k.agent = bookings.agent AND k.confirmation = bookings.confirmation)"
            " ORDER BY created_at", (max_age, min_age)).fetchall()


def conflicting_bookings(url: str) -> list[tuple]:
    """(agent, confirmation, trip id, conflict) of the bookings that a supplier has overruled."""
    with Database(url, KEPT).connect() as conn:
        if conn.execute("SELECT to_regclass('bookings')").fetchone()[0] is None:
            return []
        return conn.execute(
            "SELECT agent, confirmation, trip_id, conflict FROM bookings WHERE conflict IS NOT NULL"
            " AND NOT EXISTS (SELECT FROM kept_bookings k WHERE k.agent = bookings.agent"
            " AND k.confirmation = bookings.confirmation) ORDER BY created_at").fetchall()


def keep_booking(url: str, agent: str, confirmation: str, by: str, note: str) -> None:
    """A person says that this booking may stand although no trip knows it."""
    with Database(url, KEPT).connect() as conn:
        conn.execute("INSERT INTO kept_bookings (agent, confirmation, kept_by, note)"
                     " VALUES (%s, %s, %s, %s) ON CONFLICT DO NOTHING", (agent, confirmation, by, note))


class PostgresBookings:
    def __init__(self, db: Database, agent: str):
        self._db, self._agent = db, agent

    def works(self) -> bool:
        return True

    @staticmethod
    def _booking(row: tuple | None) -> dict[str, Any] | None:
        return {**row[2], "confirmation": row[0], "status": row[1]} if row else None

    def _by_key(self, conn: psycopg.Connection, key: str) -> dict[str, Any] | None:
        return self._booking(conn.execute(
            "SELECT confirmation, status, details FROM bookings"
            " WHERE agent = %s AND idempotency_key = %s", (self._agent, key)).fetchone())

    def create(self, prefix: str, details: dict[str, Any], key: str | None = None,
               trip_id: str | None = None) -> dict[str, Any]:
        with self._db.connect() as conn:
            while True:
                row = conn.execute(
                    "INSERT INTO bookings (confirmation, agent, idempotency_key, status, details,"
                    " trip_id) VALUES (%s, %s, %s, 'confirmed', %s, %s) ON CONFLICT DO NOTHING"
                    " RETURNING confirmation, status, details",
                    (confirmation_code(prefix), self._agent, key, Json(details),
                     trip_id)).fetchone()
                booking = self._booking(row) or (self._by_key(conn, key) if key else None)
                if booking:
                    return booking
                # otherwise the random confirmation code was taken: try another one

    def get(self, confirmation: str) -> dict[str, Any] | None:
        with self._db.connect() as conn:
            return self._booking(conn.execute(
                "SELECT confirmation, status, details FROM bookings"
                " WHERE agent = %s AND confirmation = %s", (self._agent, confirmation)).fetchone())

    def by_key(self, key: str) -> dict[str, Any] | None:
        with self._db.connect() as conn:
            return self._by_key(conn, key)

    def cancel(self, confirmation: str) -> dict[str, Any] | None:
        with self._db.connect() as conn:
            return self._booking(conn.execute(
                "UPDATE bookings SET status = 'canceled' WHERE agent = %s AND confirmation = %s"
                " RETURNING confirmation, status, details", (self._agent, confirmation)).fetchone())


class _PostgresTurn:
    caller = LOCAL

    def __init__(self, conn: psycopg.Connection, agent: str):
        self._conn, self._agent = conn, agent
        self._sessions: dict[str, dict[str, Any]] = {}

    def task(self, task_id: str) -> Task | None:
        return _load_task(self._conn, self._agent, task_id)

    def processed(self, message_id: str) -> bool:
        row = self._conn.execute(
            "SELECT processed FROM a2a_messages WHERE agent = %s AND message_id = %s",
            (self._agent, message_id)).fetchone()
        return bool(row and row[0])

    def session(self, key: str) -> dict[str, Any]:
        if key not in self._sessions:
            row = self._conn.execute("SELECT body FROM agent_sessions WHERE agent = %s AND key = %s",
                                     (self._agent, key)).fetchone()
            self._sessions[key] = row[0] if row else {}
        return self._sessions[key]

    def commit(self, task: Task, message_id: str | None = None) -> None:
        with self._conn.transaction():
            _save_task(self._conn, self._agent, task)
            for key, body in self._sessions.items():
                self._conn.execute(
                    "INSERT INTO agent_sessions (agent, key, body) VALUES (%s, %s, %s)"
                    " ON CONFLICT (agent, key) DO UPDATE SET body = excluded.body, updated_at = now()",
                    (self._agent, key, Json(body)))
            if message_id:
                self._conn.execute(
                    "INSERT INTO a2a_messages (agent, message_id, task_id, processed)"
                    " VALUES (%s, %s, %s, true)"
                    " ON CONFLICT (agent, message_id) DO UPDATE SET processed = true",
                    (self._agent, message_id, task.id))


def _load_task(conn: psycopg.Connection, agent: str, task_id: str) -> Task | None:
    row = conn.execute("SELECT body FROM a2a_tasks WHERE agent = %s AND task_id = %s",
                       (agent, task_id)).fetchone()
    return Task.from_dict(row[0]) if row else None


def _save_task(conn: psycopg.Connection, agent: str, task: Task) -> None:
    conn.execute(
        "INSERT INTO a2a_tasks (agent, task_id, context_id, body) VALUES (%s, %s, %s, %s)"
        " ON CONFLICT (agent, task_id) DO UPDATE SET body = excluded.body, updated_at = now()",
        (agent, task.id, task.context_id, Json(task.to_dict())))


class PostgresStorage:
    def __init__(self, url: str, agent: str, bookings: PostgresBookings | None = None):
        self.agent = agent
        self._db = Database(url)
        self.bookings = bookings or PostgresBookings(self._db, agent)

    def works(self) -> bool:
        try:
            with self._db.connect() as conn:
                writable = conn.execute("SELECT NOT pg_is_in_recovery()").fetchone()[0]
            return writable and self.bookings.works()
        except StorageError:
            return False

    def get_task(self, task_id: str) -> Task | None:
        with self._db.connect() as conn:
            return _load_task(conn, self.agent, task_id)

    def list_tasks(self, context_id: str | None = None) -> list[Task]:
        with self._db.connect() as conn:
            rows = conn.execute(
                "SELECT body FROM a2a_tasks WHERE agent = %s"
                " AND (%s::text IS NULL OR context_id = %s)",
                (self.agent, context_id, context_id)).fetchall()
        return [Task.from_dict(r[0]) for r in rows]

    def find_message(self, message_id: str) -> str | None:
        with self._db.connect() as conn:
            return self._claimed_by(conn, message_id)

    def _claimed_by(self, conn: psycopg.Connection, message_id: str) -> str | None:
        row = conn.execute("SELECT task_id FROM a2a_messages WHERE agent = %s AND message_id = %s",
                           (self.agent, message_id)).fetchone()
        return row[0] if row else None

    def claim(self, message_id: str, task: Task) -> str:
        with self._db.connect() as conn:
            with conn.transaction():
                claimed = conn.execute(
                    "INSERT INTO a2a_messages (agent, message_id, task_id) VALUES (%s, %s, %s)"
                    " ON CONFLICT DO NOTHING", (self.agent, message_id, task.id)).rowcount == 1
                if claimed:
                    _save_task(conn, self.agent, task)
            return task.id if claimed else (self._claimed_by(conn, message_id) or task.id)

    @contextmanager
    def turn(self, context_id: str) -> Iterator[_PostgresTurn]:
        with self._db.connect() as conn:
            conn.execute("SELECT set_config('lock_timeout', %s, false)", (f"{LOCK_TIMEOUT_MS}ms",))
            try:
                conn.execute("SELECT pg_advisory_lock(hashtextextended(%s, 0))",
                             (f"a2a:{self.agent}:{context_id}",))
            except psycopg.errors.LockNotAvailable as e:
                raise ConversationBusy("another request is still working on this conversation") from e
            # server side: notice a vanished agent host within about a minute
            for name, value in (("idle", "30"), ("interval", "10"), ("count", "3")):
                conn.execute(f"SELECT set_config('tcp_keepalives_{name}', %s, false)", (value,))
            yield _PostgresTurn(conn, self.agent)
            # closing the connection releases the lock
