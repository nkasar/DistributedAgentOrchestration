"""Circuit breakers: stop calling something that keeps failing, and notice when it is back.

closed     calls go through; several failures in a row open the breaker
open       calls are refused at once, for ``pause`` seconds
half-open  one call goes through as a test; its result closes or reopens the breaker

With a ``probe``, a cheap question to the other side, the breaker becomes half-open only after
the probe has worked. It runs in the background, so that no traveller waits for a test call to
an agent that is still dead.

A breaker belongs to a process. ``BreakerBoard`` lets the workers tell each other, so that the
second worker doesn't have to find out by itself. That is a hint, not a need: without the
database every worker simply decides alone.
"""
from __future__ import annotations

import asyncio
import logging
import math
import threading
import time
from typing import Any, Callable

from . import metrics

log = logging.getLogger(__name__)
SAME_MOMENT = 2.0       # seconds, see CircuitBreaker.failed

SCHEMA = """
CREATE TABLE IF NOT EXISTS agent_breakers (
    agent      text PRIMARY KEY,
    open_until timestamptz NOT NULL
);
"""


class CircuitOpen(Exception):
    """Refused without calling. Nothing was sent."""

    def __init__(self, name: str, retry_in: float):
        super().__init__(f"{name} has kept failing, so it isn't called for another {retry_in:.0f} s")
        self.retry_in = retry_in


class CircuitBreaker:
    """Every ``enter`` must be followed by one ``succeeded``, ``failed`` or ``left`` with the
    value that ``enter`` returned."""

    def __init__(self, name: str, failures: int = 3, pause: float = 10,
                 clock: Callable[[], float] = time.monotonic,
                 on_change: Callable[["CircuitBreaker"], None] | None = None,
                 probe: Callable[[], object] | None = None):
        self.name, self.failures, self.pause = name, failures, pause     # failures=0: never opens
        self.state = "closed"
        self._clock, self._on_change, self._probe = clock, on_change, probe
        self._prober: threading.Thread | None = None
        self._stop = threading.Event()
        self._lock = threading.Lock()
        self._failed = 0            # in a row
        self._failed_at = -math.inf
        self._until = 0.0
        self._testing = False       # half-open: the test call is on its way
        self._told = False          # open because another worker said so
        metrics.BREAKER_OPEN.labels(name).set(0)

    def enter(self) -> bool:
        """True if this call is the test. Raises CircuitOpen if it must not be made."""
        with self._lock:
            left = self._until - self._clock()
            if self.state == "open" and self._probe:
                raise CircuitOpen(self.name, max(left, 0) + 1)      # 1 s for the probe
            if self.state == "open" and left <= 0:
                self.state, self._testing = "half-open", False
            if self.state == "open":
                raise CircuitOpen(self.name, left)
            if self.state == "closed":
                return False
            if self._testing:
                raise CircuitOpen(self.name, 1.0)
            self._testing = True
            return True

    def succeeded(self, test: bool) -> None:
        with self._lock:
            if self.state == "closed":
                self._failed = 0
            if not test:
                return              # a late reply says little about now
            self.state, self._failed, self._testing, self._told = "closed", 0, False, False
        self._changed()

    def failed(self, test: bool, in_a_row: int = 1, after: float = math.inf) -> None:
        """``in_a_row``: how often this call has failed by now, other workers' tries included.
        ``after``: how many seconds it took. Quick failures at the same moment count as one: when a
        database moves to its other copy, all calls of that moment fail, and the next ones work."""
        with self._lock:
            if not test:
                if self.state != "closed":
                    return
                now = self._clock()
                same = max(after, now - self._failed_at) < SAME_MOMENT
                if not same:
                    self._failed_at = now
                self._failed = max(self._failed + (not same), in_a_row)
                if not self.failures or self._failed < self.failures:
                    return
            self.state, self._testing, self._told = "open", False, False
            self._until = self._clock() + self.pause
            self._start_probing()
        self._changed()

    def left(self, test: bool) -> None:
        """The call ended without telling anything about the other side."""
        if test:
            with self._lock:
                self._testing = False

    def hear(self, open_for: float | None) -> None:
        """What the other workers say: open for so many seconds, not positive if that time is over,
        or None if it is not open. Then a call has worked since the breaker opened."""
        with self._lock:
            if open_for and open_for > 0:
                if self.failures and self.state == "closed":
                    self.state, self._told = "open", True
                    self._until = self._clock() + min(open_for, self.pause)
                    self._start_probing()
                    metrics.BREAKER_OPEN.labels(self.name).set(1)
            elif self._told and self.state == "open":
                self._until = self._clock()         # one of them got through: test it now
            elif open_for is None and self.state == "half-open" and not self._testing:
                # no test needed any more. Otherwise, of two travellers who come at the same time,
                # one would be the test and the other would hear that the agent is down
                self.state, self._failed, self._told = "closed", 0, False
                log.warning("circuit breaker for %s: closed, it works for another worker", self.name)

    def close(self) -> None:
        """Stop probing."""
        self._stop.set()

    def _start_probing(self) -> None:       # with the lock held
        if self._probe and not self._prober and not self._stop.is_set():
            self._prober = threading.Thread(target=self._keep_probing, daemon=True)
            self._prober.start()

    def _keep_probing(self) -> None:
        while not self._stop.wait(min(0.2, self.pause)):
            with self._lock:
                if self.state != "open":
                    self._prober = None
                    return
                if self._until > self._clock():
                    continue
            try:
                self._probe()
                works = True
            except Exception:
                works = False
            with self._lock:
                if works:
                    self.state, self._testing, self._prober = "half-open", False, None
                    metrics.BREAKER_OPEN.labels(self.name).set(0)
                    return
                self._until, self._told = self._clock() + self.pause, False
            self._changed()

    def _changed(self) -> None:
        log.warning("circuit breaker for %s: %s", self.name, self.state)
        metrics.BREAKER_OPEN.labels(self.name).set(self.state == "open")
        if self._on_change:
            self._on_change(self)


class BreakerBoard:
    """Open breakers of all workers, in the database."""

    def __init__(self, database_url: str):
        from .storage.postgres import Database
        self._db = Database(database_url, SCHEMA)

    def publish(self, breaker: CircuitBreaker) -> None:
        with self._db.connect() as conn:
            if breaker.state == "open":
                conn.execute(
                    "INSERT INTO agent_breakers VALUES (%s, now() + make_interval(secs => %s))"
                    " ON CONFLICT (agent) DO UPDATE SET open_until = excluded.open_until",
                    (breaker.name, breaker.pause))
            else:
                conn.execute("DELETE FROM agent_breakers WHERE agent = %s", (breaker.name,))

    def read(self) -> dict[str, float]:
        with self._db.connect() as conn:
            return dict(conn.execute(
                "SELECT agent, extract(epoch FROM open_until - now())::float8 FROM agent_breakers"
            ).fetchall())

    async def follow(self, breakers: dict[str, CircuitBreaker], every: float = 1.0) -> None:
        """Pass on what the others say, until canceled."""
        while True:
            try:
                seen: dict[str, Any] = await asyncio.to_thread(self.read)
                for name, breaker in breakers.items():
                    breaker.hear(seen.get(name))
            except Exception as e:      # no database: decide alone
                log.debug("breaker board: %s", e)
            await asyncio.sleep(every)
