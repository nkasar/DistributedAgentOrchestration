"""Temporal worker + client helpers."""
from __future__ import annotations

import asyncio
import logging
import os
import threading
from datetime import timedelta
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING, Any

from temporalio.client import Client
from temporalio.worker import Worker

from ..a2a import A2AClient, A2AServer, HttpTransport, InProcessTransport
from ..agents import build_flight_agent, build_help_agent, build_hotel_agent
from ..breaker import CircuitBreaker
from ..config import Settings
from ..events import EventSink
from ..stopping import FINISH_SECONDS
from .activities import LANE_SIZE, LANES, TravelActivities
from .agent_workflow import AgentWorkflow
from .plan_activities import PlanActivities
from .reconcile import FindBookings, FindConflicts, KeepBooking, Reconciler, ReconcileWorkflow, StaffWorkflow
from .workflow import TASK_QUEUE, TripWorkflow

if TYPE_CHECKING:
    from ..breaker import BreakerBoard

log = logging.getLogger(__name__)
FINISH = timedelta(seconds=FINISH_SECONDS)     # for running activities when the worker stops


def build_remotes(settings: Settings, flight_url: str | None = None,
                  hotel_url: str | None = None, tracer=None,
                  help_url: str | None = None) -> dict[str, A2AClient]:
    """A2A clients for the activities. With no URLs the specialists run in this process
    (handy for a demo, but their task state is lost when the worker restarts).
    The Help Desk Agent is included when RAG is available (or ``help_url`` is given)."""
    def client(transport) -> A2AClient:
        return A2AClient(transport, tracer, caller="TripWorkflow")

    if flight_url and hotel_url:
        remotes = {"flight": client(HttpTransport(flight_url, token=settings.flight_token)),
                   "hotel": client(HttpTransport(hotel_url, token=settings.hotel_token))}
    else:
        remotes = {
            "flight": client(InProcessTransport(A2AServer(build_flight_agent(settings)))),
            "hotel": client(InProcessTransport(A2AServer(build_hotel_agent(settings)))),
        }
    if help_url:
        remotes["help"] = client(HttpTransport(help_url, token=settings.help_token))
    else:
        help_agent = build_help_agent(settings)
        if help_agent is not None:
            remotes["help"] = client(InProcessTransport(A2AServer(help_agent)))
    return remotes


MEET_SECONDS = 10       # a worker waits so long for the agents before it starts

# Workflow tasks at the same time, each in a thread. They only compute, so more would not be faster;
# the default of 500 is more than the container may have, and the worker stops working there.
WORKFLOW_TASKS = 32


class Workers:
    """One worker for the trips and one per lane, started and stopped together."""

    def __init__(self, workers: list[Worker], activities: TravelActivities,
                 board: "BreakerBoard | None"):
        self._workers, self.activities, self._board = workers, activities, board
        self._following: asyncio.Task | None = None

    def _share_breakers(self) -> None:
        board, breakers = self._board, self.activities.breakers

        def publish(breaker: CircuitBreaker) -> None:
            def run() -> None:
                try:
                    board.publish(breaker)
                except Exception as e:      # the other workers find out by themselves
                    log.warning("could not share the state of %s: %s", breaker.name, e)
            threading.Thread(target=run, daemon=True).start()
        if board:
            for breaker in breakers.values():
                breaker._on_change = publish
            self._following = asyncio.create_task(board.follow(breakers))

    async def __aenter__(self) -> "Workers":
        self._share_breakers()
        await asyncio.gather(*(w.__aenter__() for w in self._workers))
        return self

    async def __aexit__(self, *exc: Any) -> None:
        self._stop_sharing()
        await asyncio.gather(*(w.__aexit__(*exc) for w in self._workers))

    def _stop_sharing(self) -> None:
        if self._following:
            self._following.cancel()
        for breaker in self.activities.breakers.values():
            breaker.close()

    async def _meet_agents(self) -> None:
        """Get every agent's card before the first traveller comes. Otherwise the first call to an
        agent takes two round trips in the time for one, and a slow agent looks like a dead one."""
        async def meet(name: str, client: A2AClient) -> None:
            try:
                await asyncio.to_thread(client.ping, MEET_SECONDS)
            except Exception as e:      # it is down: the breaker's probe meets it later
                log.warning("could not reach the %s agent at the start: %s", name, e)
        await asyncio.gather(*(meet(n, c) for n, c in self.activities.remotes.items()))

    async def run(self, stop: asyncio.Event) -> None:
        """Until ``stop``; then takes no new work and finishes what is running."""
        await self._meet_agents()
        self._share_breakers()
        running = asyncio.gather(*(w.run() for w in self._workers))
        ready = Path(os.environ["A2A_READY_FILE"]) if os.environ.get("A2A_READY_FILE") else None
        if ready:       # there is no port to ask, so a file says that this worker takes work
            asyncio.get_running_loop().call_later(1, ready.touch)
        stopping = asyncio.create_task(stop.wait())
        await asyncio.wait({running, stopping}, return_when=asyncio.FIRST_COMPLETED)
        if ready:
            ready.unlink(missing_ok=True)
        if stopping.done():
            self._stop_sharing()
            await asyncio.gather(*(w.shutdown() for w in self._workers))
        stopping.cancel()
        await running


def make_worker(client: Client, remotes: dict[str, A2AClient], task_queue: str = TASK_QUEUE,
                *, settings: Settings | None = None, llm_client: Any = None,
                sink: EventSink | None = None,
                find_bookings: FindBookings | None = None,
                find_conflicts: FindConflicts | None = None,
                keep_booking: KeepBooking | None = None) -> "Workers":
    """``find_bookings`` feeds the reconciliation job; by default it reads the database, and
    without one there is no such job."""
    if find_bookings is None and settings and settings.database_url:
        from ..storage import postgres
        find_bookings = partial(postgres.confirmed_bookings, settings.database_url)
        keep_booking = partial(postgres.keep_booking, settings.database_url)
        find_conflicts = partial(postgres.conflicting_bookings, settings.database_url)
    acts = TravelActivities(remotes, settings=settings, llm_client=llm_client, sink=sink)
    everywhere = acts.all + PlanActivities(acts).all
    activities = list(everywhere)
    if find_bookings:
        reconciler = Reconciler(client, acts, find_bookings, keep_booking, find_conflicts)
        activities += [reconciler.reconcile, reconciler.staff_action]
    board = None
    if settings and settings.database_url:
        from ..breaker import BreakerBoard
        board = BreakerBoard(settings.database_url)
    # The main queue also knows every activity: trips from before the lanes use it.
    main = Worker(client, task_queue=task_queue, workflows=[TripWorkflow, AgentWorkflow, ReconcileWorkflow, StaffWorkflow],
                  activities=activities, graceful_shutdown_timeout=FINISH,
                  max_concurrent_workflow_tasks=WORKFLOW_TASKS)
    lanes = [Worker(client, task_queue=f"{task_queue}-{lane}", activities=everywhere,
                    max_concurrent_activities=LANE_SIZE, graceful_shutdown_timeout=FINISH) for lane in dict.fromkeys((*LANES, *remotes))]
    return Workers([main, *lanes], acts, board)
