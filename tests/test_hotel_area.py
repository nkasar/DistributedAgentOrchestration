"""Hotel area preferences ("near the airport") across turns, in the offline and Claude brains."""
import json

import pytest

from tests.test_claude_brain import FakeClaude, last_tool_output, text, tool
from travel_a2a.a2a import A2AClient, A2AServer, InProcessTransport, TaskState
from travel_a2a.agents import TravelAgent, build_flight_agent, build_hotel_agent
from travel_a2a.agents.hotel_agent import HOTEL_TOOLS
from travel_a2a.agents.orchestrator_prompt import orchestrator_system
from travel_a2a.config import Settings
from travel_a2a.services import HotelService
from travel_a2a.services.hotels import AREAS, normalize_area


# ------------------------------------------------------------------- service
@pytest.mark.parametrize("words, area", [
    ("book me a hotel near the airport", "Near Airport"),
    ("somewhere close to the airport please", "Near Airport"),
    ("an airport hotel", "Near Airport"),
    ("in the city centre", "City Centre"),
    ("downtown", "City Centre"),
    ("the historic quarter", "Old Town"),
    ("old town", "Old Town"),
    ("by the river", "Waterfront"),
    ("Business District", "Business District"),
    ("fly from London to Paris", None),
    ("a hotel at the airport", "Near Airport"),
])
def test_area_words(words, area):
    assert normalize_area(words) == area


def test_area_search_returns_only_that_area():
    svc = HotelService()
    plain = svc.search("Paris", "2026-12-15", 3, 1)
    assert {o["hotel_id"] for o in plain} == {"HPAR1", "HPAR2", "HPAR3"}   # unchanged
    assert svc.search("Paris", "2026-12-15", 3, 1, area="any") == plain
    for area in AREAS:
        offers = svc.search("Paris", "2026-12-15", 3, 1, area=area)
        assert len(offers) >= 2 and {o["area"] for o in offers} == {area}
        assert [o["total_price"] for o in offers] == sorted(o["total_price"] for o in offers)
        assert len({o["hotel_id"] for o in offers}) == len(offers)
    assert svc.search("Paris", "2026-12-15", 3, 1, area="near the airport") \
        == svc.search("Paris", "2026-12-15", 3, 1, area="Near Airport")
    with pytest.raises(ValueError, match="unknown area"):
        svc.search("Paris", "2026-12-15", 3, 1, area="on the moon")


def test_area_offers_can_be_booked():
    svc = HotelService()
    offer = svc.search("Tokyo", "2026-12-03", 1, 2, area="Near Airport")[0]
    booking = svc.book(offer, "Grace Hopper")
    assert booking["area"] == "Near Airport" and booking["status"] == "confirmed"


# ---------------------------------------------------------- offline brain
def travel_agent(mode="mock", client=None):
    specialists = Settings(mode="mock")

    def remote(agent):
        return A2AClient(InProcessTransport(A2AServer(agent)), caller="Travel Agent")
    return TravelAgent(Settings(mode=mode), {"flight": remote(build_flight_agent(specialists)),
                                             "hotel": remote(build_hotel_agent(specialists))},
                       client=client)


def test_offline_area_said_later_in_the_conversation():
    travel = travel_agent()
    for t in ("Book me a flight from London to Paris on December 15 for 1 person",
              "the cheapest", "Ada Lovelace"):
        r = travel.chat("s", t)
    assert "book a hotel in Paris" in r
    r = travel.chat("s", "yes, book me a hotel near the airport")
    assert "How many nights" in r
    r = travel.chat("s", "3 nights")
    assert r.count("Near Airport") >= 2 and "Waterfront" not in r
    travel.chat("s", "option 1")
    assert travel.trip("s").bookings["hotel"]["area"] == "Near Airport"


def test_offline_flight_and_airport_hotel_in_one_message():
    travel = travel_agent()
    travel.chat("s", "Book me a flight from London to Paris on December 15 for 1 person "
                     "and a hotel near the airport")
    travel.chat("s", "the cheapest")
    r = travel.chat("s", "Ada Lovelace")             # flight booked -> hotel starts, no yes/no
    assert "Booked!" in r and "How many nights" in r
    r = travel.chat("s", "2 nights")
    assert "Near Airport" in r and "City Centre" not in r


# ----------------------------------------------------------- Claude brains
def test_hotel_tool_and_prompt_offer_the_area():
    schema = next(t for t in HOTEL_TOOLS if t["name"] == "search_hotels")["input_schema"]
    assert schema["properties"]["area"]["enum"] == ["any", *AREAS]
    assert "area" in schema["required"]                       # strict tools: always sent
    system = orchestrator_system({"hotel": {}, "flight": {}})
    assert "several things" in system and "Near Airport" in system


def test_claude_hotel_agent_keeps_the_area_across_turns():
    searched = []

    def search(area):
        def step(msgs):
            searched.append(area)
            return [tool("search_hotels", {"city": "Paris", "check_in": "2026-12-15", "nights": 2,
                                           "guests": 1, "area": area}, f"s{len(searched)}")]
        return step

    def list_options(msgs):
        offers = last_tool_output(msgs)
        return [text("Options:\n" + "\n".join(f"{i}. {o['name']} ({o['area']})"
                                               for i, o in enumerate(offers, 1)))]

    def book_first(msgs):
        offers = json.loads(next(m for m in reversed(msgs) if m["role"] == "user"
                                 and isinstance(m["content"], list))["content"][0]["content"])
        return [tool("book_hotel", {"hotel_id": offers[0]["hotel_id"],
                                    "check_in": offers[0]["check_in"],
                                    "guest_name": "Ada Lovelace"}, "b1")]

    fake = FakeClaude([
        search("Near Airport"), list_options,                    # turn 1: asks near the airport
        search("Near Airport"), list_options,                    # turn 2: 3 nights? re-search
        book_first, lambda msgs: [text("Booked " + last_tool_output(msgs)["confirmation"])],
    ])
    agent = build_hotel_agent(Settings(mode="claude"), client=fake)
    c = A2AClient(InProcessTransport(A2AServer(agent)))
    t = c.send_message("A hotel near the airport in Paris from Dec 15, 2 nights, just me")
    assert t.state == TaskState.INPUT_REQUIRED and "(Near Airport)" in t.reply_text
    assert "(City Centre)" not in t.reply_text
    t = c.send_message("Is there anything cheaper?", task_id=t.id)
    t = c.send_message("The first one, for Ada Lovelace", task_id=t.id)
    assert t.state == TaskState.COMPLETED
    assert t.artifacts[0].data["area"] == "Near Airport"
    # the model saw the whole conversation each time (multi-turn memory)
    assert fake.calls[-1]["n_messages"] > fake.calls[0]["n_messages"] + 6
    assert "keep using it in later searches" in fake.calls[0]["system"]


def test_claude_orchestrator_passes_an_earlier_area_to_the_hotel_agent():
    def send(agent, message, data=None, id_="x"):
        args = {"agent": agent, "message": message, **({"data": data} if data else {})}
        return [tool("send_to_agent", args, id_)]

    def relay(msgs):
        out = json.loads(msgs[-1]["content"][0]["content"])
        return [text(f"[{out['agent']}] {out['reply']}")]

    def start_hotel(msgs):
        flight = json.loads(msgs[-1]["content"][0]["content"])["artifacts"][-1]
        return send("hotel", "Hotel for 3 nights", {
            "city": flight["destination"], "check_in": flight["arrive"][:10], "nights": 3,
            "guests": flight["passengers"], "guest_name": flight["passenger_name"],
            "area": "Near Airport"}, "h1")

    fake = FakeClaude([
        send("flight", "Fly from London to Paris on 2026-12-15 for 1 person", id_="f1"), relay,
        send("flight", "the cheapest", id_="f2"), relay,
        send("flight", "Ada Lovelace", id_="f3"), start_hotel, relay,
        send("hotel", "option 1", id_="h2"), relay,
    ])
    travel = travel_agent(mode="claude", client=fake)
    travel.chat("c", "Book me a flight from London to Paris on Dec 15 for 1 person and a "
                     "hotel near the airport")
    travel.chat("c", "the cheapest")
    r = travel.chat("c", "Ada Lovelace")
    assert "Near Airport" in r and "City Centre" not in r
    travel.chat("c", "option 1")
    trip = travel.trip("c")
    assert trip.bookings["hotel"]["area"] == "Near Airport"
    assert trip.bookings["flight"]["confirmation"].startswith("FL")
    # turn 3 still had turn 1's request in the model's context
    assert "hotel near the airport" in json.dumps(fake.calls[4]["messages"], default=str)
