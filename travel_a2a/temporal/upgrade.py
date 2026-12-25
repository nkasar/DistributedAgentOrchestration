"""Before an upgrade: would the trips that are running now survive the new code?

A worker continues a trip by replaying its history. If new workflow code decides something else
at some point of it, the trip gets stuck. This check replays real histories with the code that
is installed here, without changing anything.
"""
from __future__ import annotations

from dataclasses import dataclass, field

from temporalio.client import Client
from temporalio.worker import Replayer

from .agent_workflow import AgentWorkflow
from .reconcile import ReconcileWorkflow
from .workflow import TripWorkflow


@dataclass
class ReplayReport:
    checked: int = 0
    broken: dict[str, str] = field(default_factory=dict)      # trip id -> what went wrong


async def replay_trips(client: Client, finished: int = 50) -> ReplayReport:
    """Every open trip, and the latest ``finished`` ones for paths that no open trip has taken."""
    report = ReplayReport()
    replayer = Replayer(workflows=[TripWorkflow, AgentWorkflow, ReconcileWorkflow],
                        data_converter=client.data_converter)
    for query, limit in (("ExecutionStatus = 'Running'", None),
                         ("ExecutionStatus != 'Running'", finished)):
        if limit == 0:
            continue
        async for trip in client.list_workflows(f"WorkflowType IN ('TripWorkflow', 'AgentWorkflow') AND {query}",
                                                limit=limit):
            history = await client.get_workflow_handle(trip.id, run_id=trip.run_id).fetch_history()
            result = await replayer.replay_workflow(history, raise_on_replay_failure=False)
            report.checked += 1
            if result.replay_failure:
                report.broken[trip.id] = str(result.replay_failure).splitlines()[0][:300]
    return report
