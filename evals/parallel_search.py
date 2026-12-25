"""How much waiting does the parallel hotel search save?

    python -m evals.parallel_search

Plays the same trip with the switch off and on, for several supplier speeds, through the real
workflow and agents. Only the supplier's delay is simulated.
"""
from __future__ import annotations

import asyncio
import logging
import os
import statistics
import time
import uuid

from temporalio.testing import WorkflowEnvironment

from travel_a2a.a2a import A2AClient, A2AServer, InProcessTransport
from travel_a2a.agents import build_flight_agent, build_hotel_agent
from travel_a2a.config import Settings
from travel_a2a.temporal import TripParams, TripWorkflow
from travel_a2a.temporal.worker import make_worker

DELAYS = (0.0, 1.0, 3.0)
REPEAT = 3
CHOICES = ["The cheapest one, please.", "Ada Lovelace", "Option 2"]
FIRST = "Fly from New York to Paris on 2031-12-15 for 2 people, and I need a hotel there too"
TRIPS = {"nights known at the start": [FIRST + " for 4 nights.", *CHOICES],
         "nights asked later": [FIRST + ".", *CHOICES[:2], "4 nights", CHOICES[2]]}


async def play(client, delay: float, turns: list[str], parallel: bool) -> list[float]:
    """Seconds the traveller waited in each turn."""
    settings = Settings(mode="mock", database_url="", rag_enabled=False, approval_over_usd=0,
                        supplier_delay=delay)
    agents = {"flight": build_flight_agent(settings), "hotel": build_hotel_agent(settings)}
    remotes = {k: A2AClient(InProcessTransport(A2AServer(a))) for k, a in agents.items()}
    queue = f"bench-{uuid.uuid4().hex[:8]}"
    waits = []
    async with make_worker(client, remotes, queue, settings=settings):
        trip = await client.start_workflow(
            TripWorkflow.run, TripParams(parallel_search=parallel, help_desk=False),
            id=queue, task_queue=queue)
        for text in turns:
            started = time.perf_counter()
            await trip.execute_update(TripWorkflow.chat, text)
            waits.append(time.perf_counter() - started)
        assert (await trip.result()).outcome == "completed"
    return waits


async def main() -> None:
    logging.disable(logging.ERROR)
    async with await WorkflowEnvironment.start_local(
            dev_server_existing_path=os.environ.get("TEMPORAL_DEV_SERVER_PATH"),
            dev_server_log_level="error") as env:
        await play(env.client, 0, TRIPS["nights asked later"], False)      # warm-up
        print("\nmedian seconds the traveller waits (per turn, then in total)")
        for name, turns in TRIPS.items():
            for delay in DELAYS:
                async def runs(parallel: bool) -> list[list[float]]:
                    return [await play(env.client, delay, turns, parallel) for _ in range(REPEAT)]
                # both ways side by side, so that both see the same load
                waits = await asyncio.gather(runs(False), runs(True))
                totals = [statistics.median(map(sum, w)) for w in waits]
                for label, w, total in zip(("one by one", "parallel"), waits, totals):
                    per_turn = "  ".join(f"{statistics.median(c):4.1f}" for c in zip(*w))
                    print(f"{name:24} supplier {delay:.0f} s  {label:10}  {per_turn:28} "
                          f"total {total:5.2f}")
                print(f"{'':24} saved {totals[0] - totals[1]:.2f} s "
                      f"({100 * (1 - totals[1] / totals[0]):.0f}%)")


if __name__ == "__main__":
    asyncio.run(main())
