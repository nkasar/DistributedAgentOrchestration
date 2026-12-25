"""Can anything be booked right now? Asked by the page, and before a message is passed on."""
from __future__ import annotations

import asyncio
import time
from datetime import timedelta
from typing import Any, Awaitable, Callable, TypeVar

from temporalio.client import Client, WorkflowUpdateRPCTimeoutOrCancelledError
from temporalio.service import RPCError, RPCStatusCode

from ..region import Region, RegionReplaced
from ..storage import StorageError

T = TypeVar("T")
KEEP = 2.0                  # seconds that an answer is reused, however many pages ask
UNREACHABLE = (RPCError, RuntimeError, OSError)     # RuntimeError: the client never connected
ANSWERS = {RPCStatusCode.NOT_FOUND, RPCStatusCode.INVALID_ARGUMENT, RPCStatusCode.ALREADY_EXISTS,
           RPCStatusCode.FAILED_PRECONDITION, RPCStatusCode.PERMISSION_DENIED,
           RPCStatusCode.UNAUTHENTICATED, RPCStatusCode.UNIMPLEMENTED}     # not a sign of an outage
MESSAGES = {
    "temporal": "The booking system can't be reached, so nothing new can be booked right now. "
                "Your trip is saved, and this page goes on when the system is back.",
    "region": "This address is not in use any more: another one has taken over your trip. Please reload the "
              "page, or open the usual address again.",
    "database": "The booking database can't be reached, so nothing new can be booked right now. "
                "Your trip is saved."}


class SystemDown(Exception):
    """Temporal or the database can't be reached. With Temporal, a message may have arrived."""

    def __init__(self, what: str = "temporal") -> None:
        super().__init__(MESSAGES[what])


class Health:
    def __init__(self, temporal: Client, database_url: str = "", takeover: float = 0, region: str = ""):
        self._temporal, self._db, self._region = temporal, None, None
        self._replaced = False
        if database_url:
            from ..storage.postgres import Database
            self._db = Database(database_url, "SELECT 1")
            if region:
                self._region = Region(self._db, region)
        self._takeover = takeover       # another copy may need so long to take over
        self._down_since: dict[str, float] = {}
        self._checks: dict[str, asyncio.Future] = {}
        self._answers: dict[str, tuple[float, bool]] = {}
        self._locks = {"temporal": asyncio.Lock(), "database": asyncio.Lock()}

    async def _works(self, name: str, check: Awaitable[Any]) -> bool:
        async with self._locks[name]:
            asked, works = self._answers.get(name, (-KEEP, False))
            if time.monotonic() - asked < KEEP:
                check.close()
                return works
            try:
                works = bool(await asyncio.wait_for(check, 4))
            except (*UNREACHABLE, StorageError, asyncio.TimeoutError):
                works = False
            self._answers[name] = (time.monotonic(), works)
            if works:
                self._down_since.pop(name, None)
            else:
                self._down_since.setdefault(name, time.monotonic())
            return works

    async def temporal(self) -> bool:
        return await self._works("temporal", self._temporal.service_client.check_health(
            timeout=timedelta(seconds=2)))

    async def database(self) -> bool:
        def ask() -> bool:
            if self._region:
                try:
                    self._region.number()
                    self._replaced = False
                except RegionReplaced:
                    self._replaced = True
                return True
            with self._db.connect() as conn:
                return conn.execute("SELECT 1").fetchone() is not None

        async def check() -> bool:
            return await asyncio.to_thread(ask)
        return self._db is None or await self._works("database", check())

    def refuse_if_replaced(self) -> None:
        """Another region is in charge, so nothing that happens here would count."""
        if self._replaced:
            raise SystemDown("region")

    def _given_up(self, name: str) -> bool:
        since = self._down_since.get(name)
        return since is not None and time.monotonic() - since >= self._takeover

    async def usable(self, name: str) -> bool:
        """Like ``temporal`` and ``database``, but gives another copy the time to take over. Only
        the first ones to ask wait: after that time the answer is no at once."""
        while True:
            if self._given_up(name):        # known to be down: don't make anyone wait for a slow no
                check = self._checks.get(name)
                if check is None or check.done():
                    check = self._checks[name] = asyncio.ensure_future(getattr(self, name)())
                await asyncio.wait({check}, timeout=1)
                return check.done() and check.result()
            if await getattr(self, name)():
                return True
            await asyncio.sleep(0.5)

    async def watch(self, every: float = 5) -> None:
        """Keeps asking, so that this copy knows about an outage before a traveller hits it."""
        while True:
            await self.report()
            await asyncio.sleep(every)

    async def report(self) -> dict[str, Any]:
        await asyncio.gather(self.temporal(), self.database())
        if self._replaced:
            return {"ok": False, "down": ["region"], "message": MESSAGES["region"]}
        temporal, database = not self._given_up("temporal"), not self._given_up("database")
        down = [n for n, works in (("temporal", temporal), ("database", database)) if not works]
        return {"ok": not down, "down": down, "message": MESSAGES[down[0]] if down else ""}

    async def guard(self, call: Callable[[], Awaitable[T]], again: bool = True) -> T:
        """Make a call to Temporal. If it breaks because a copy of Temporal or its database is
        lost, make it once more, unless a second one would do harm (``again``)."""
        if self._region:
            await self.database()
            self.refuse_if_replaced()
        began = time.monotonic()
        while True:
            try:
                return await self._guard(call)
            except (RPCError, WorkflowUpdateRPCTimeoutOrCancelledError) as e:
                if isinstance(e, RPCError) and e.status in ANSWERS:
                    raise
                if not again or time.monotonic() - began >= self._takeover:
                    raise SystemDown from e
            await asyncio.sleep(1)

    async def _guard(self, call: Callable[[], Awaitable[T]]) -> T:
        """Wait for ``call`` only while Temporal is there. A turn can take a minute, so a time
        limit alone could not tell a slow turn from an outage."""
        if not await self.usable("temporal"):
            raise SystemDown
        task, missed = asyncio.ensure_future(call()), 0
        try:
            while not (await asyncio.wait({task}, timeout=5))[0]:
                missed = 0 if await self.temporal() else missed + 1
                if missed >= 2 and self._given_up("temporal"):
                    raise SystemDown
            return task.result()
        finally:
            task.cancel()
