"""A trip survives a restart of the specialist agents, because their state is in Postgres.

Needs A2A_TEST_DATABASE_URL (see docs/DURABLE_AGENTS.md); skipped without it.
"""
import asyncio

import pytest

pytest.importorskip("temporalio")

from tests.test_temporal_workflow import QUEUE, BrokenHotelClient, _env, _start  # noqa: E402
from travel_a2a.config import Settings  # noqa: E402
from travel_a2a.temporal import TripWorkflow  # noqa: E402
from travel_a2a.temporal.cli import DEMO_SCRIPT  # noqa: E402
from travel_a2a.temporal.worker import build_remotes, make_worker  # noqa: E402


def test_flight_is_rolled_back_after_the_flight_agent_restarted(database_url):
    """The bug that started this: the restarted agent had forgotten the booking, so the
    rollback ended in 'needs manual follow-up'."""
    async def scenario():
        async with await _env() as env:
            handle = await _start(env)
            async with make_worker(env.client, build_remotes(Settings()), QUEUE):
                for turn in DEMO_SCRIPT[:3]:                      # flight booked, hotel pending
                    await handle.execute_update(TripWorkflow.chat, turn)
            remotes = build_remotes(Settings())                   # brand-new agent processes
            remotes["hotel"] = BrokenHotelClient()
            async with make_worker(env.client, remotes, QUEUE):
                await handle.execute_update(TripWorkflow.chat, DEMO_SCRIPT[3])
                await handle.execute_update(TripWorkflow.chat, "cancel everything")
                result = await handle.result()
            assert result.outcome == "compensated"
            assert "flight" in result.canceled, result.notes
    asyncio.run(scenario())


def test_trip_completes_after_both_agents_restart_mid_conversation(database_url):
    async def scenario():
        async with await _env() as env:
            handle = await _start(env)
            for turn in DEMO_SCRIPT:                              # new agents for every turn
                async with make_worker(env.client, build_remotes(Settings()), QUEUE):
                    reply = await handle.execute_update(TripWorkflow.chat, turn)
                    assert "restarted" not in reply
            assert (await handle.result()).outcome == "completed"
    asyncio.run(scenario())
