"""TripWorkflow tests on a throwaway local Temporal dev server.

(The time-skipping test server does not support workflow Updates, which carry
the chat turns, so these tests use the real dev server and short timeouts.)
The first run downloads the Temporal CLI. Set TEMPORAL_DEV_SERVER_PATH to use
an existing `temporal` binary instead.
"""
import asyncio
import os
import uuid

import pytest

temporalio = pytest.importorskip("temporalio")

from temporalio.testing import WorkflowEnvironment  # noqa: E402
from temporalio.worker import Replayer  # noqa: E402

from travel_a2a.a2a import A2AError, AgentCard  # noqa: E402
from travel_a2a.a2a.server import UNSUPPORTED_OPERATION  # noqa: E402
from travel_a2a.config import Settings  # noqa: E402
from travel_a2a.temporal import TripParams, TripWorkflow  # noqa: E402
from travel_a2a.temporal.cli import DEMO_SCRIPT, start_trip  # noqa: E402
from travel_a2a.temporal.worker import build_remotes, make_worker  # noqa: E402

QUEUE = "test-travel"


class BrokenHotelClient:
    """Stands in for a Hotel Agent that rejects every request (non-retryable)."""
    card = AgentCard(name="Hotel Agent", description="broken", skills=[])

    def send_message(self, *a, **kw):
        raise A2AError(UNSUPPORTED_OPERATION, "hotel agent rejected the request")

    def cancel_task(self, *a, **kw):
        raise A2AError(UNSUPPORTED_OPERATION, "nope")


def run(coro):
    return asyncio.run(coro)


async def _env():
    path = os.environ.get("TEMPORAL_DEV_SERVER_PATH")
    return await WorkflowEnvironment.start_local(dev_server_existing_path=path)


async def _start(env, idle=1800):
    return await start_trip(env.client, f"t-{uuid.uuid4().hex[:6]}", idle, task_queue=QUEUE)


def test_full_trip_survives_worker_restart_and_replays():
    async def scenario():
        async with await _env() as env:
            remotes = build_remotes(Settings())
            handle = await _start(env)
            async with make_worker(env.client, remotes, QUEUE):      # worker #1
                for turn in DEMO_SCRIPT[:3]:
                    await handle.execute_update(TripWorkflow.chat, turn)
            async with make_worker(env.client, remotes, QUEUE):      # worker #2 replays history
                status = await handle.query(TripWorkflow.status)
                assert status["bookings"].get("flight") and status["phase"] == "hotel"
                await handle.execute_update(TripWorkflow.chat, DEMO_SCRIPT[3])
                reply = await handle.execute_update(TripWorkflow.chat, DEMO_SCRIPT[4])
                result = await handle.result()
            assert "Your itinerary" in reply
            assert result.outcome == "completed"
            assert set(result.bookings) == {"flight", "hotel"}
            # Determinism check: the recorded history replays cleanly against the code.
            await Replayer(workflows=[TripWorkflow]).replay_workflow(await handle.fetch_history())
    run(scenario())


def test_hotel_failure_compensates_flight():
    async def scenario():
        async with await _env() as env:
            remotes = build_remotes(Settings())
            remotes["hotel"] = BrokenHotelClient()
            flight_client = remotes["flight"]
            async with make_worker(env.client, remotes, QUEUE):
                handle = await _start(env)
                for turn in DEMO_SCRIPT[:2]:
                    await handle.execute_update(TripWorkflow.chat, turn)
                assert "3. Cancel everything" in await handle.execute_update(
                    TripWorkflow.chat, "Ada Lovelace")
                reply = await handle.execute_update(TripWorkflow.chat, "3")
                result = await handle.result()
            assert "I canceled the trip" in reply
            assert result.outcome == "compensated" and "flight" in result.canceled
            conf = result.canceled["flight"]["confirmation"]
            booking = flight_client.transport.server.agent.canceller.__self__.get(conf)
            assert booking["status"] == "canceled"      # really canceled at the Flight Agent
    run(scenario())


def test_idle_trip_expires_and_rolls_back():
    async def scenario():
        async with await _env() as env:
            async with make_worker(env.client, build_remotes(Settings()), QUEUE):
                handle = await _start(env, idle=3)
                for turn in DEMO_SCRIPT[:3]:          # flight booked, hotel question pending
                    await handle.execute_update(TripWorkflow.chat, turn)
                result = await handle.result()        # idle timer fires after 3 s
            assert result.outcome == "expired"
            assert "flight" in result.canceled and not result.bookings
    run(scenario())


def test_cancel_trip_update():
    async def scenario():
        async with await _env() as env:
            async with make_worker(env.client, build_remotes(Settings()), QUEUE):
                handle = await _start(env)
                await handle.execute_update(TripWorkflow.chat, "Fly from Paris to Rome")
                reply = await handle.execute_update(TripWorkflow.cancel_trip)
                result = await handle.result()
            assert reply.startswith("Trip canceled")
            assert result.outcome == "canceled"
    run(scenario())
