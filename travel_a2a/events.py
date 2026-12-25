"""Live event channel: lets a UI watch agent-to-agent traffic and LLM tokens.

Temporal Updates return only the final reply. To show progress *while* a turn
runs, activities emit small events (A2A request/response, LLM text deltas) to
an ``EventSink``. The web server's ``EventHub`` fans them out to browsers over
Server-Sent Events. When the worker runs in another process it posts events
to the web server with ``HttpEventSink``.

Events are best effort: losing one never affects the booking itself.
"""
from __future__ import annotations

import asyncio
import contextvars
import json
import logging
import threading
import time
import urllib.request
import uuid
from collections import defaultdict, deque
from concurrent.futures import ThreadPoolExecutor
from typing import Any, AsyncIterator, Callable, Protocol

from .a2a.models import Message, Task
from .copies import copies

log = logging.getLogger(__name__)

# Which trip (workflow id) the current activity works for. asyncio.to_thread copies it.
current_trip: contextvars.ContextVar[str | None] = contextvars.ContextVar("current_trip", default=None)

# Who wants to hear what an in-process agent is doing during the current call (None: nobody).
progress_listener: contextvars.ContextVar[Callable[[dict[str, Any]], None] | None] = \
    contextvars.ContextVar("progress_listener", default=None)


def report_progress(event: dict[str, Any]) -> None:
    """Called by an agent while it works. A no-op without a listener, for example when the
    agent runs behind HTTP. A failing listener never breaks the agent's answer."""
    listener = progress_listener.get()
    if listener is not None:
        try:
            listener(event)
        except Exception as e:
            log.debug("progress listener failed: %s", e)


class TokenStream:
    """Batches text pieces into numbered ``help_token`` events (about 10 per second; the
    first piece goes out at once). ``run`` and ``seq`` let a UI spot a restarted answer or a
    missing piece."""

    def __init__(self, run: str, interval: float = 0.1):
        self.run = run
        self.interval = interval
        self._buf: list[str] = []
        self._seq = 0
        self._last = float("-inf")

    def add(self, text: str) -> None:
        if text:
            self._buf.append(text)
            if time.monotonic() - self._last >= self.interval:
                self.flush()

    def flush(self) -> None:
        if self._buf:
            report_progress({"type": "help_token", "run": self.run, "seq": self._seq,
                             "text": "".join(self._buf)})
            self._buf.clear()
            self._seq += 1
            self._last = time.monotonic()


class EventSink(Protocol):
    def emit(self, trip_id: str, event: dict[str, Any]) -> None: ...


class NullSink:
    def emit(self, trip_id: str, event: dict[str, Any]) -> None:
        pass


def new_event(type_: str, **fields: Any) -> dict[str, Any]:
    """The id lets a page skip an event it already has from the log."""
    return {"type": type_, "id": uuid.uuid4().hex, "ts": time.time(), **fields}


class HttpEventSink:
    """POSTs events to ``{base_url}/{trip_id}`` from a background thread (fire and forget).
    Every copy of the web server gets them: any of them may have the trip's page open."""

    SKIP = 5.0      # seconds without posts to a copy that didn't answer

    def __init__(self, base_url: str, token: str = ""):
        self.base_url = base_url.rstrip("/")
        self._headers = {"Content-Type": "application/json"}
        if token:
            self._headers["Authorization"] = f"Bearer {token}"
        # one thread: streamed text must arrive in the order it was written
        self._pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="events")
        self._skip: dict[str, float] = {}

    def _post(self, trip_id: str, event: dict[str, Any]) -> None:
        data = json.dumps(event).encode("utf-8")
        for base, host in copies(self.base_url):
            if self._skip.get(base, 0) > time.monotonic():
                continue
            req = urllib.request.Request(f"{base}/{trip_id}", method="POST", data=data,
                                         headers={**self._headers, "Host": host})
            try:
                urllib.request.urlopen(req, timeout=2).close()
                self._skip.pop(base, None)
            except OSError:
                self._skip[base] = time.monotonic() + self.SKIP

    def emit(self, trip_id: str, event: dict[str, Any]) -> None:
        self._pool.submit(self._post, trip_id, event)


class EventTracer:
    """A2AClient tracer that turns A2A traffic into events (and optionally prints it)."""

    def __init__(self, sink: EventSink, console=None):
        self.sink = sink
        self.console = console

    def _emit(self, event: dict[str, Any]) -> None:
        trip_id = current_trip.get()
        if trip_id:
            self.sink.emit(trip_id, new_event(**event))

    def request(self, src: str, dst: str, msg: Message) -> None:
        if self.console:
            self.console.request(src, dst, msg)
        self._emit({"type_": "a2a_request", "from": src, "to": dst,
                    "task_id": msg.task_id, "text": msg.text, "data": msg.data or None})

    def response(self, src: str, dst: str, task: Task) -> None:
        if self.console:
            self.console.response(src, dst, task)
        self._emit({"type_": "a2a_response", "from": src, "to": dst, "task_id": task.id,
                    "state": task.state.value, "text": task.reply_text,
                    "artifacts": [a.data for a in task.artifacts] or None,
                    "usage": ((task.status.message.metadata or {}).get("usage")
                              if task.status.message else None)})


class EventHub:
    """In-process fan-out to async subscribers; keeps a short backlog per trip.

    Events with ``"transient": True`` (help desk progress) go to the browsers connected now
    but not into the backlog: the final reply replaces them anyway, and they would push the
    chat transcript out."""

    def __init__(self, backlog: int = 200):
        self._ids: dict[str, dict[str, None]] = defaultdict(dict)     # latest event ids per trip
        self._size = backlog
        self._subs: dict[str, set[asyncio.Queue]] = defaultdict(set)
        self._backlog: dict[str, deque] = defaultdict(lambda: deque(maxlen=backlog))
        self._lock = threading.Lock()
        self._loop: asyncio.AbstractEventLoop | None = None

    def bind(self, loop: asyncio.AbstractEventLoop) -> None:
        self._loop = loop

    def _deliver(self, trip_id: str, event: dict[str, Any]) -> None:
        for q in list(self._subs.get(trip_id, ())):
            q.put_nowait(event)

    def emit(self, trip_id: str, event: dict[str, Any]) -> None:  # thread-safe
        if not event.get("transient"):
            with self._lock:
                ids = self._ids[trip_id]
                if event.get("id") in ids:      # came live and from the shared log
                    return
                if event.get("id"):
                    ids[event["id"]] = None
                    if len(ids) > 2 * self._size:
                        del ids[next(iter(ids))]
                self._backlog[trip_id].append(event)
        loop = self._loop
        if loop is None or loop.is_closed():
            return
        try:
            running = asyncio.get_running_loop()
        except RuntimeError:
            running = None
        if running is loop:
            self._deliver(trip_id, event)
        else:
            loop.call_soon_threadsafe(self._deliver, trip_id, event)

    async def subscribe(self, trip_id: str) -> AsyncIterator[dict[str, Any]]:
        q: asyncio.Queue = asyncio.Queue()
        with self._lock:
            backlog = list(self._backlog.get(trip_id, ()))
        self._subs[trip_id].add(q)
        try:
            for e in backlog:
                yield e
            while True:
                yield await q.get()
        finally:
            self._subs[trip_id].discard(q)
            if not self._subs[trip_id]:
                del self._subs[trip_id]

    def watched(self) -> list[str]:
        """The trips that a page is listening to."""
        return list(self._subs)

    def history(self, trip_id: str) -> list[dict[str, Any]]:
        with self._lock:
            return list(self._backlog.get(trip_id, ()))
