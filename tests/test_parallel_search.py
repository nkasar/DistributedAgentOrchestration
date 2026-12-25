"""Searching hotels while the flight is being chosen (the switch is off by default)."""
import asyncio
import time
from datetime import date

import pytest

pytest.importorskip("temporalio")

from temporalio.worker import Replayer  # noqa: E402

from tests.test_trip_controls import chat, system  # noqa: E402
from travel_a2a.agents.trip_logic import early_hotel_facts  # noqa: E402
from travel_a2a.config import Settings  # noqa: E402
from travel_a2a.temporal import TripWorkflow  # noqa: E402

TODAY = date(2031, 1, 1)
FIRST = "Fly from New York to Paris on December 15 for 2 people, and a hotel for 4 nights"
FACTS = {"city": "Paris", "check_in": "2031-12-15", "guests": 2, "nights": 4}


def sent(system_, trip, agent):
    return [e for e in system_.hub.history(trip.id)
            if e["type"] == "a2a_request" and e["to"] == agent]


def test_early_search_needs_every_fact_and_uses_the_latest():
    assert early_hotel_facts([FIRST], TODAY) == FACTS
    assert early_hotel_facts([FIRST, "near the airport, 3 nights"], TODAY) == {
        **FACTS, "nights": 3, "area": "Near Airport"}
    for missing in ("Fly to Paris on December 15 for 2 people, and a hotel",
                    "Fly to Paris for 2 people, hotel for 4 nights",
                    "Fly to Paris on December 15, hotel for 4 nights",
                    "Fly on December 15 for 2 people, hotel for 4 nights"):
        assert early_hotel_facts([missing], TODAY) is None
    assert Settings().parallel_search is False


def test_a_slow_hotel_search_does_not_hold_up_the_flights_and_survives_restarts(monkeypatch):
    from travel_a2a.services.hotels import HotelService
    search, searches = HotelService.search, []

    def slow(self, *args, **kwargs):
        searches.append(args)
        time.sleep(1.5)
        return search(self, *args, **kwargs)
    monkeypatch.setattr(HotelService, "search", slow)

    async def scenario():
        async with system() as s:
            # continue-as-new after every turn: the running search must not get lost
            h = await s.start(parallel_search=True, max_turns_per_run=1)
            h = s.client.get_workflow_handle_for(TripWorkflow.run, h.id)
            started = time.monotonic()
            assert "flight options" in await chat(h, FIRST)
            assert time.monotonic() - started < 1.4
            first_run = (await h.query(TripWorkflow.status))["run_id"]
            reply = await chat(h, "the cheapest", "Ada Lovelace")
            assert "Booked!" in reply and "1. " in reply
            assert len(searches) == 1                       # the early result was used
            await chat(h, "option 1")
            assert (await h.result()).outcome == "completed"
            assert len(sent(s, h, "Hotel Agent")) == 3
            old = s.client.get_workflow_handle(h.id, run_id=first_run)
            for run in (old, h):
                await Replayer(workflows=[TripWorkflow]).replay_workflow(await run.fetch_history())
    asyncio.run(scenario())


def test_an_abandoned_trip_closes_the_early_request():
    async def scenario():
        async with system() as s:
            h = await s.start(parallel_search=True, idle_timeout_seconds=1)
            await chat(h, FIRST)
            assert (await h.result()).outcome == "expired"
            assert len(sent(s, h, "Hotel Agent")) == 1
            assert "hotel" not in (await h.result()).bookings
    asyncio.run(scenario())
