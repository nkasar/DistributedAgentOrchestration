"""End-to-end: user <-> Travel Agent <-> Flight/Hotel agents."""
import json
import urllib.request

from travel_a2a import Settings, build_system
from travel_a2a.a2a import TaskState


def run(travel, turns, session="s"):
    return [travel.chat(session, t) for t in turns]


def test_full_trip_inprocess():
    travel, _ = build_system(Settings(mode="mock"))
    replies = run(travel, [
        "Fly me from New York to Paris on December 15 for 2 people and book a hotel too",
        "the cheapest",
        "Ada Lovelace",
        "4 nights",
        "option 2",
    ])
    assert "[Flight Agent]" in replies[0] and "1." in replies[0]
    assert "[Hotel Agent]" in replies[2] and "nights" in replies[2]   # hand-off happened
    assert "Your itinerary" in replies[-1] and "Total" in replies[-1]
    trip = travel.trip("s")
    assert trip.done
    assert trip.bookings["hotel"]["city"] == "Paris"
    assert trip.bookings["hotel"]["guest_name"] == "Ada Lovelace"
    assert trip.refs["flight"].state == TaskState.COMPLETED


def test_orchestrator_offers_hotel_and_user_declines():
    travel, _ = build_system(Settings(mode="mock"))
    replies = run(travel, ["From London to Tokyo on 2026-12-03, just me", "1", "Grace Hopper", "no thanks"])
    assert "hotel in Tokyo" in replies[2]
    assert "no hotel" in replies[3].lower() and "hotel" not in travel.trip("s").bookings


def test_sessions_are_isolated():
    travel, _ = build_system(Settings(mode="mock"))
    travel.chat("a", "Fly from Paris to Rome")
    travel.chat("b", "Fly from Tokyo to Sydney")
    assert travel.trip("a").refs["flight"].context_id != travel.trip("b").refs["flight"].context_id


def test_full_trip_over_http():
    travel, servers = build_system(Settings(mode="mock", flight_port=0, hotel_port=0),
                                   transport="http")
    try:
        url = travel.remotes["flight"].card.url
        card = json.loads(urllib.request.urlopen(url + ".well-known/agent-card.json").read())
        assert card["name"] == "Flight Agent" and card["skills"][0]["id"] == "book_flight"
        replies = run(travel, ["From Seattle to Chicago on 2026-12-05 for 2 people, with a hotel",
                               "1", "Ada Lovelace", "3 nights", "cheapest"])
        assert "Your itinerary" in replies[-1]
    finally:
        for s in servers:
            s.shutdown()
