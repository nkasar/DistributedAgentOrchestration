"""What needs a person right now: trips that can't be undone, stuck trips, leftover bookings."""
from __future__ import annotations

import time
from dataclasses import dataclass, field

from temporalio.client import Client

from .reconcile import ReconcileReport, ReconcileWorkflow
from .workflow import ATTENTION

OPEN_TRIPS = "WorkflowType IN ('TripWorkflow', 'AgentWorkflow') AND ExecutionStatus = 'Running'"
# Temporal sets this after a few failed tries; the limit is in deploy/distributed/temporal/dynamic.yaml
STUCK = OPEN_TRIPS + " AND TemporalReportedProblems IS NOT NULL"


@dataclass
class TripInTrouble:
    id: str
    needs: str                  # "person": it has given up | "undoing": it is still trying
    since: float                # when the rollback began (Unix time)
    what: list[str]

    @property
    def seconds(self) -> float:
        return max(0.0, time.time() - self.since)


@dataclass
class Attention:
    open_trips: int = 0
    trips: list[TripInTrouble] = field(default_factory=list)
    stuck: list[str] = field(default_factory=list)
    leftovers: list[str] = field(default_factory=list)      # lines of the last bookings check
    checked_at: float | None = None                         # when that check ended

    def needing(self, what: str) -> list[TripInTrouble]:
        return [t for t in self.trips if t.needs == what]


async def look(client: Client) -> Attention:
    found = Attention()
    async for trip in client.list_workflows(OPEN_TRIPS):
        found.open_trips += 1
        mark = (await trip.memo()).get(ATTENTION)
        if mark:
            found.trips.append(TripInTrouble(trip.id, mark["needs"], mark["since"], mark["what"]))
    found.trips.sort(key=lambda t: t.since)
    found.stuck = [trip.id async for trip in client.list_workflows(STUCK)]
    checks = [c async for c in client.list_workflows(
        "WorkflowType = 'ReconcileWorkflow' AND ExecutionStatus = 'Completed'", limit=20)]
    if checks:
        last = max(checks, key=lambda c: c.close_time)
        report: ReconcileReport = await client.get_workflow_handle_for(
            ReconcileWorkflow.run, last.id, run_id=last.run_id).result()
        found.leftovers, found.checked_at = report.attention, last.close_time.timestamp()
    return found
