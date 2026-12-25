"""In-memory storage: the offline default. State is lost when the process ends.

It keeps serialized copies, like a database would, so an agent can't change stored state
without committing it."""
from __future__ import annotations

import copy
import json
import threading
import time
from contextlib import contextmanager
from typing import Any, Iterator

from ..a2a.models import Task
from ..auth import LOCAL
from .base import ConversationBusy
from .codes import confirmation_code

LOCK_TIMEOUT = 5.0        # less than callers wait, so that they hear why


class MemoryBookings:
    def __init__(self) -> None:
        self._bookings: dict[str, dict[str, Any]] = {}
        self._keys: dict[str, str] = {}
        self._trips: dict[str, tuple[str | None, float]] = {}
        self._lock = threading.Lock()

    def create(self, prefix: str, details: dict[str, Any], key: str | None = None,
               trip_id: str | None = None) -> dict[str, Any]:
        with self._lock:
            if key is not None and key in self._keys:
                return copy.deepcopy(self._bookings[self._keys[key]])
            code = confirmation_code(prefix)
            while code in self._bookings:
                code = confirmation_code(prefix)
            booking = {**copy.deepcopy(details), "confirmation": code, "status": "confirmed"}
            self._bookings[code] = booking
            self._trips[code] = (trip_id, time.time())
            if key is not None:
                self._keys[key] = code
            return copy.deepcopy(booking)

    def get(self, confirmation: str) -> dict[str, Any] | None:
        with self._lock:
            return copy.deepcopy(self._bookings.get(confirmation))

    def by_key(self, key: str) -> dict[str, Any] | None:
        with self._lock:
            return copy.deepcopy(self._bookings.get(self._keys.get(key, "")))

    def all(self) -> list[dict[str, Any]]:
        with self._lock:
            return copy.deepcopy(list(self._bookings.values()))

    def confirmed(self) -> list[tuple[str, str | None, float]]:
        """(confirmation, trip id, age in seconds) of every booking that stands."""
        with self._lock:
            return [(code, trip_id, time.time() - made) for code, (trip_id, made)
                    in self._trips.items() if self._bookings[code]["status"] == "confirmed"]

    def cancel(self, confirmation: str) -> dict[str, Any] | None:
        with self._lock:
            booking = self._bookings.get(confirmation)
            if booking is not None:
                booking["status"] = "canceled"
            return copy.deepcopy(booking)


class _MemoryTurn:
    caller = LOCAL

    def __init__(self, storage: "MemoryStorage"):
        self._storage = storage
        self._sessions: dict[str, dict[str, Any]] = {}

    def task(self, task_id: str) -> Task | None:
        return self._storage.get_task(task_id)

    def processed(self, message_id: str) -> bool:
        with self._storage._guard:
            return message_id in self._storage._processed

    def session(self, key: str) -> dict[str, Any]:
        if key not in self._sessions:
            with self._storage._guard:
                self._sessions[key] = json.loads(self._storage._sessions.get(key, "{}"))
        return self._sessions[key]

    def commit(self, task: Task, message_id: str | None = None) -> None:
        # serialize first, so a failure leaves the stored state untouched
        task_json = json.dumps(task.to_dict())
        sessions = {k: json.dumps(v) for k, v in self._sessions.items()}
        s = self._storage
        with s._guard:
            s._tasks[task.id] = task_json
            s._sessions.update(sessions)
            if message_id:
                s._messages.setdefault(message_id, task.id)
                s._processed.add(message_id)


class MemoryStorage:
    def __init__(self) -> None:
        self.bookings = MemoryBookings()
        self._tasks: dict[str, str] = {}
        self._sessions: dict[str, str] = {}
        self._messages: dict[str, str] = {}
        self._processed: set[str] = set()
        self._locks: dict[str, threading.Lock] = {}
        self._guard = threading.Lock()

    def get_task(self, task_id: str) -> Task | None:
        with self._guard:
            raw = self._tasks.get(task_id)
        return Task.from_dict(json.loads(raw)) if raw else None

    def list_tasks(self, context_id: str | None = None) -> list[Task]:
        with self._guard:
            raws = list(self._tasks.values())
        tasks = [Task.from_dict(json.loads(raw)) for raw in raws]
        return [t for t in tasks if context_id is None or t.context_id == context_id]

    def find_message(self, message_id: str) -> str | None:
        with self._guard:
            return self._messages.get(message_id)

    def claim(self, message_id: str, task: Task) -> str:
        with self._guard:
            if message_id not in self._messages:
                self._messages[message_id] = task.id
                self._tasks[task.id] = json.dumps(task.to_dict())
            return self._messages[message_id]

    @contextmanager
    def turn(self, context_id: str) -> Iterator[_MemoryTurn]:
        with self._guard:
            lock = self._locks.setdefault(context_id, threading.Lock())
        if not lock.acquire(timeout=LOCK_TIMEOUT):
            raise ConversationBusy("another request is still working on this conversation")
        try:
            yield _MemoryTurn(self)
        finally:
            lock.release()
