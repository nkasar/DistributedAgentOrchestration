"""Compares the agents' bookings with what the trips know, and cancels what is left over.

The saga undoes everything it knows about. This job is the safety net below it: it finds a
booking that no trip knows, whatever the reason was. A leftover is canceled only when that is
certain: its trip has ended and doesn't list it. Everything else is reported for a person.
"""
from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass, field
from datetime import timedelta
from typing import Any, Callable, Iterable

from temporalio import activity, workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ApplicationError

with workflow.unsafe.imports_passed_through():
    from temporalio.client import (Client, Schedule, ScheduleActionStartWorkflow,
                                   ScheduleAlreadyRunningError, ScheduleIntervalSpec, ScheduleSpec,
                                   ScheduleUpdate, WorkflowExecutionStatus,
                                   WorkflowQueryFailedError)
    from temporalio.service import RPCError, RPCStatusCode

    from ..events import new_event
    from .activities import TravelActivities, UndoRequest
    from .workflow import TASK_QUEUE, TripWorkflow

log = logging.getLogger(__name__)

SCHEDULE_ID = "reconcile-bookings"
DAY = 24 * 3600
# (agent, confirmation, trip id, age in seconds) of the bookings between two ages
FindBookings = Callable[[float, float], Iterable[tuple[str, str, "str | None", float]]]
# (agent, confirmation, who, why): a person says that a leftover booking may stand
KeepBooking = Callable[[str, str, str, str], None]
# () -> (agent, confirmation, trip id, what) of bookings that the supplier has overruled
FindConflicts = Callable[[], Iterable[tuple[str, str, "str | None", str]]]
ENDED_WITHOUT_RESULT = "its trip was stopped from outside"


@dataclass
class ReconcileParams:
    fix: bool = True                # cancel certain leftovers; False: only report them
    min_age_seconds: float = 600    # younger bookings may belong to a turn that still runs
    max_age_seconds: float = 7 * DAY
    # Temporal deletes the history of ended trips (after a day by default). A missing trip
    # says something only about a booking that is younger than that.
    history_kept_seconds: float = DAY


@dataclass
class ReconcileReport:
    checked: int = 0
    canceled: list[str] = field(default_factory=list)
    attention: list[str] = field(default_factory=list)      # for a person


@workflow.defn
class ReconcileWorkflow:
    @workflow.run
    async def run(self, params: ReconcileParams) -> ReconcileReport:
        return await workflow.execute_activity_method(
            Reconciler.reconcile, params, start_to_close_timeout=timedelta(minutes=10),
            heartbeat_timeout=timedelta(minutes=2), retry_policy=RetryPolicy(maximum_attempts=5))


@dataclass
class StaffAction:
    """What a person does about something that no trip can repair by itself."""
    action: str                 # "cancel" | "keep" a leftover booking, "stop" a stuck trip
    target: str                 # confirmation code, or trip ID
    by: str
    note: str = ""


@workflow.defn
class StaffWorkflow:
    @workflow.run
    async def run(self, action: StaffAction) -> str:
        return await workflow.execute_activity_method(
            Reconciler.staff_action, action, start_to_close_timeout=timedelta(minutes=1),
            schedule_to_close_timeout=timedelta(minutes=3), retry_policy=RetryPolicy(maximum_attempts=5))


class Reconciler:
    def __init__(self, client: Client, agents: TravelActivities, find_bookings: FindBookings,
                 keep_booking: KeepBooking | None = None,
                 find_conflicts: FindConflicts | None = None):
        self._client, self._agents, self._find = client, agents, find_bookings
        self._keep = keep_booking
        self._conflicts = find_conflicts or (lambda: [])

    async def _audit(self, trip_id: str, a: StaffAction, about: str) -> None:
        """Before anything is done. The id is the same in every attempt."""
        event = new_event("repair", id=activity.info().workflow_id, action=a.action, by=a.by,
                          note=a.note, about=[about])
        if await asyncio.to_thread(self._agents.sink.emit, trip_id, event) is False:
            raise ApplicationError("the event log is unavailable, so nothing was done", type="NoAudit")

    @activity.defn(name="staff_action")
    async def staff_action(self, a: StaffAction) -> str:
        def no(why: str) -> ApplicationError:
            return ApplicationError(why, type="Refused", non_retryable=True)
        if not a.by.strip():
            raise no("a repair needs the name of the person who makes it")
        if a.action in ("keep", "stop") and not a.note.strip():
            raise no("please say why")
        if a.action == "stop":
            return await self._stop_trip(a, no)
        found = [b for b in await asyncio.to_thread(lambda: list(self._find(0, 10 * 365 * DAY)))
                 if b[1] == a.target]
        if not found and a.action == "keep":
            found = [(c[0], c[1], None, 0) for c in await asyncio.to_thread(lambda: list(self._conflicts()))
                     if c[1] == a.target]
        if not found:
            raise no(f"there is no confirmed booking {a.target} that still needs a person")
        agent, code, trip_id, age = found[0]
        if trip_id:
            verdict, why = await self._judge(code, trip_id, age, ReconcileParams())
            if verdict == "ok" and why != "too old to tell":
                raise no(f"booking {code} is in order: {why}. Nothing was done")
        if a.action == "keep":
            if self._keep is None:
                raise no("keeping a leftover booking needs a database")
            await self._audit(trip_id or "bookings", a, f"{agent} booking {code}")
            await asyncio.to_thread(self._keep, agent, code, a.by, a.note)
            return f"{agent} booking {code} stays. The bookings check won't report it again."
        if a.action != "cancel":
            raise no("the action must be cancel, keep or stop")
        await self._audit(trip_id or "bookings", a, f"{agent} booking {code}")
        await asyncio.to_thread(self._agents._undo_sync, UndoRequest(
            agent, f"staff:{activity.info().workflow_id}", code), activity.info().attempt)
        return f"Canceled {agent} booking {code}."

    async def _stop_trip(self, a: StaffAction, no: Callable[[str], ApplicationError]) -> str:
        trip = self._client.get_workflow_handle_for(TripWorkflow.run, a.target)
        try:
            if (await trip.describe()).status != WorkflowExecutionStatus.RUNNING:
                raise no("this trip has ended already")
        except RPCError as e:
            if e.status == RPCStatusCode.NOT_FOUND:
                raise no("there is no such trip") from e
            raise
        try:
            await trip.query(TripWorkflow.status, rpc_timeout=timedelta(seconds=10))
        except (RPCError, WorkflowQueryFailedError):
            pass                        # it can't even say how it is
        else:
            raise no("this trip works. Cancel it on the page, or use --retry or --close")
        await self._audit(a.target, a, f"trip {a.target}")
        await trip.terminate(f"stopped by {a.by}: {a.note}")
        left = [f"{b[0]} booking {b[1]}" for b in await asyncio.to_thread(
            lambda: list(self._find(0, 10 * 365 * DAY))) if b[2] == a.target]
        return f"Trip {a.target} is stopped. " + (
            "Now cancel or keep what it had booked: " + ", ".join(left) if left else "It had booked nothing.")

    async def _judge(self, code: str, trip_id: str, age: float,
                     p: ReconcileParams) -> tuple[str, str]:
        """("ok" | "leftover" | "attention", why)."""
        trip = self._client.get_workflow_handle_for(TripWorkflow.run, trip_id)
        try:
            state = (await trip.describe()).status
        except RPCError as e:
            if e.status != RPCStatusCode.NOT_FOUND:
                raise
            return ("attention", "its trip does not exist") if age < p.history_kept_seconds \
                else ("ok", "too old to tell")
        if state == WorkflowExecutionStatus.RUNNING:
            try:
                status = await trip.query(TripWorkflow.status, rpc_timeout=timedelta(seconds=20))
            except (RPCError, WorkflowQueryFailedError):
                # reported as a stuck trip; it must not keep the other bookings from being checked
                return "ok", "its trip does not answer"
            if code in status["bookings"].values() or status["unanswered"] or status["undoing"]:
                return "ok", "the trip knows it or is still finding out"
            return "attention", "its open trip does not know it"
        if state != WorkflowExecutionStatus.COMPLETED:
            return "attention", ENDED_WITHOUT_RESULT
        result = await trip.result()
        if code not in [b.get("confirmation") for b in result.bookings.values()]:
            return "leftover", f"its trip ended as {result.outcome} without it"
        if result.outcome in ("completed", "expired", "closed"):
            return "ok", "part of a finished trip"
        return "attention", f"its trip ended as {result.outcome}, but it still stands"

    async def _counts_on(self, trip_id: str, code: str) -> bool:
        """Does the trip believe that it has this booking?"""
        trip = self._client.get_workflow_handle_for(TripWorkflow.run, trip_id)
        try:
            state = (await trip.describe()).status
            if state == WorkflowExecutionStatus.RUNNING:
                return code in (await trip.query(
                    TripWorkflow.status, rpc_timeout=timedelta(seconds=20)))["bookings"].values()
            if state != WorkflowExecutionStatus.COMPLETED:
                return False
            return code in [b.get("confirmation") for b in (await trip.result()).bookings.values()]
        except WorkflowQueryFailedError:
            return False                # reported as a stuck trip
        except RPCError as e:
            if e.status != RPCStatusCode.NOT_FOUND:
                raise
            return False

    @activity.defn(name="reconcile")
    async def reconcile(self, p: ReconcileParams) -> ReconcileReport:
        report = ReconcileReport()
        found = await asyncio.to_thread(
            lambda: list(self._find(p.min_age_seconds, p.max_age_seconds)))
        nameless = []
        for agent, code, trip_id, age in found:
            activity.heartbeat()
            report.checked += 1
            if not trip_id:
                nameless.append(f"{agent} booking {code}")
                continue
            verdict, why = await self._judge(code, trip_id, age, p)
            if verdict == "ok":
                continue
            line = f"{agent} booking {code} (trip {trip_id}): {why}"
            if verdict == "leftover" and p.fix:
                try:
                    await asyncio.to_thread(self._agents._undo_sync,
                                            UndoRequest(agent, f"reconcile:{code}", code),
                                            activity.info().attempt)
                    report.canceled.append(line)
                    verdict = "canceled"
                except Exception as e:      # go on with the others; the next run tries again
                    line += f"; canceling it failed: {e}"
            if verdict != "canceled":
                report.attention.append(line)
            log.warning("reconciliation, %s: %s", verdict, line)
            await asyncio.to_thread(self._agents.sink.emit, trip_id, new_event(
                "reconciled", verdict=verdict, agent=agent, confirmation=code, reason=why))
        for agent, code, trip_id, what in await asyncio.to_thread(lambda: list(self._conflicts())):
            activity.heartbeat()
            if trip_id and await self._counts_on(trip_id, code):
                report.attention.append(f"{agent} booking {code} (trip {trip_id}): {what}, but its trip counts on it")
        if nameless:    # one line: made before trip IDs were stored, or not by a trip at all
            report.attention.append(f"{len(nameless)} booking(s) without a trip ID can't be checked: "
                                    + ", ".join(nameless[:5]) + (" ..." if len(nameless) > 5 else ""))
        return report


async def ensure_schedule(client: Client, minutes: int, fix: bool,
                          task_queue: str = TASK_QUEUE) -> None:
    """Run the job every ``minutes``. Every worker calls this at its start; the last one wins."""
    schedule = Schedule(
        action=ScheduleActionStartWorkflow(ReconcileWorkflow.run, ReconcileParams(fix=fix),
                                           id=SCHEDULE_ID, task_queue=task_queue),
        spec=ScheduleSpec(intervals=[ScheduleIntervalSpec(every=timedelta(minutes=minutes))]))
    try:
        await client.create_schedule(SCHEDULE_ID, schedule)
    except ScheduleAlreadyRunningError:
        def renew(current: Any) -> ScheduleUpdate:
            schedule.state = current.description.schedule.state     # stays paused if it was
            return ScheduleUpdate(schedule=schedule)
        await client.get_schedule_handle(SCHEDULE_ID).update(renew)
