"""Storage contract shared by the in-memory and the Postgres implementation.

An agent process holds no state of its own. Each ``SendMessage`` runs as one *turn*:

1. A new task and its ``messageId`` are claimed together, so a retry finds the same task.
2. The turn takes the conversation's lock and reads the last committed state.
3. The agent works. A booking is created under an idempotency key derived from the task.
4. The task, the conversation and the ``messageId`` are committed together.

If the process dies before step 4, nothing of the turn is kept except the booking, and the
retry finds that through its key.
"""
from __future__ import annotations

from typing import TYPE_CHECKING, Any, ContextManager, Protocol

from ..auth import Caller

if TYPE_CHECKING:   # a2a.server imports this module
    from ..a2a.models import Task


class StorageError(Exception):
    """The store is unreachable, busy, or the lock was lost. The caller should retry."""


class ConversationBusy(StorageError):
    """Another request still works on this conversation. The agent itself is fine."""


class BookingStore(Protocol):
    def create(self, prefix: str, details: dict[str, Any], key: str | None = None,
               trip_id: str | None = None) -> dict[str, Any]:
        """Store a booking and give it a confirmation code. If ``key`` was used before, the
        original booking is returned and nothing is created."""

    def get(self, confirmation: str) -> dict[str, Any] | None: ...
    def by_key(self, key: str) -> dict[str, Any] | None: ...

    def cancel(self, confirmation: str) -> dict[str, Any] | None:
        """Mark as canceled (idempotent). None if there is no such booking."""


class Turn(Protocol):
    """Exclusive access to one conversation (A2A ``contextId``)."""

    caller: Caller          # who sent the message; set by the server

    def task(self, task_id: str) -> Task | None: ...
    def processed(self, message_id: str) -> bool: ...

    def session(self, key: str) -> dict[str, Any]:
        """The brain's state for ``key``. Changes to it are saved by ``commit``."""

    def commit(self, task: Task, message_id: str | None = None) -> None: ...


class Storage(Protocol):
    bookings: BookingStore

    def get_task(self, task_id: str) -> Task | None: ...
    def list_tasks(self, context_id: str | None = None) -> list[Task]: ...

    def find_message(self, message_id: str) -> str | None:
        """The task a message was claimed for, or None if the message is new."""

    def claim(self, message_id: str, task: Task) -> str:
        """Store a new task and its first ``messageId`` atomically. Returns the task id to
        use, which is an earlier one if the message had already been claimed."""

    def turn(self, context_id: str) -> ContextManager[Turn]: ...
