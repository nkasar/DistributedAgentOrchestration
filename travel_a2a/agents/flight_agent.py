"""Flight Agent: searches and books airline tickets."""
from __future__ import annotations

from datetime import date
from typing import Any

from ..a2a import AgentCard, AgentSkill
from ..brains import DomainSpec, Slot, SlotFillingBrain
from ..brains import extractors as ex
from ..config import Settings
from ..services import FlightService
from ..storage import open_storage
from .specialist import SpecialistAgent, cancel_skill

CARD = AgentCard(
    name="Flight Agent",
    description="Searches airline inventory and books flight tickets. Multi-turn: asks for "
                "missing details (origin, destination, date, passengers, passenger name).",
    skills=[AgentSkill(
        id="book_flight", name="Book a flight", tags=["travel", "flight", "booking"],
        description="Find one-way flights between two cities and book the one the traveller picks.",
        examples=["Fly from New York to Paris on 2026-12-15 for 2 people"]),
        cancel_skill("flight")],
)


def _cabin(text: str) -> str | None:
    t = text.lower()
    for cabin in ("business", "premium", "economy"):
        if cabin in t:
            return cabin
    return None


def flight_spec(service: FlightService) -> DomainSpec:
    def first_date(text: str) -> str | None:
        dates = ex.extract_dates(text)
        return dates[0] if dates else None

    def fmt(o: dict) -> str:
        stops = "nonstop" if o["stops"] == 0 else f"{o['stops']} stop"
        return (f"{o['airline']} {o['flight_id']} {o['origin_code']}->{o['destination_code']}, "
                f"departs {o['depart'].replace('T', ' ')}, arrives {o['arrive'].replace('T', ' ')}, "
                f"{stops}, ${o['price_per_person']:.2f} pp (${o['total_price']:.2f} total)")

    def fmt_booking(b: dict) -> str:
        return (f"Booked! Confirmation {b['confirmation']}: {fmt(b)} for {b['passenger_name']} "
                f"({b['passengers']} passenger(s)).")

    return DomainSpec(
        noun="flight",
        search_slots=[
            Slot("origin", "Which city are you flying from?",
                 lambda t: ex.city_after(t, "from", "leaving", "departing"), ex.bare_city),
            Slot("destination", "Where would you like to fly to?",
                 lambda t: ex.city_after(t, "to", "into", "arriving in"), ex.bare_city),
            Slot("depart_date", "What date do you want to depart? (e.g. 2026-12-15 or Dec 15)",
                 first_date, first_date),
            Slot("passengers", "How many passengers are travelling?",
                 ex.explicit_party_size, ex.bare_int),
            Slot("cabin", "Which cabin?", _cabin, _cabin, default="economy"),
        ],
        booking_slots=[
            Slot("passenger_name", "What is the full name of the lead passenger?",
                 ex.explicit_name, ex.bare_name),
        ],
        search=lambda s: service.search(s["origin"], s["destination"], s["depart_date"],
                                        int(s["passengers"]), s.get("cabin", "economy")),
        book=lambda offer, s, permit: permit.book(service.book, offer, s["passenger_name"]),
        format_option=fmt,
        format_booking=fmt_booking,
        id_key="flight_id",
        label_keys=("airline",),
    )


# ----------------------------------------------------------------- Claude mode
FLIGHT_TOOLS: list[dict[str, Any]] = [
    {
        "name": "search_flights",
        "description": "Search one-way flights. Returns up to 3 offers sorted by total price. "
                       "Cities must be full city names (e.g. 'New York') or IATA codes.",
        "input_schema": {
            "type": "object",
            "properties": {
                "origin": {"type": "string"},
                "destination": {"type": "string"},
                "depart_date": {"type": "string", "description": "YYYY-MM-DD"},
                "passengers": {"type": "integer"},
                "cabin": {"type": "string", "enum": ["economy", "premium", "business"]},
            },
            "required": ["origin", "destination", "depart_date", "passengers", "cabin"],
            "additionalProperties": False,
        },
        "strict": True,
    },
    {
        "name": "book_flight",
        "description": "Book a flight offer returned by search_flights. Only call after the "
                       "traveller chose an offer and gave the lead passenger's full name.",
        "input_schema": {
            "type": "object",
            "properties": {
                "flight_id": {"type": "string"},
                "depart": {"type": "string", "description": "the offer's 'depart' value"},
                "passenger_name": {"type": "string"},
            },
            "required": ["flight_id", "depart", "passenger_name"],
            "additionalProperties": False,
        },
        "strict": True,
    },
]


def _flight_system() -> str:
    return (
        "You are the Flight Agent in a multi-agent travel system. Another agent (the Travel "
        "Agent) sends you messages on behalf of a traveller; your replies are relayed to them.\n"
        f"Today is {date.today().isoformat()}.\n"
        "Workflow: collect origin, destination, departure date and number of passengers "
        "(cabin defaults to economy) -> call search_flights -> list the options as a numbered "
        "list with airline, times and price -> wait for the traveller to choose -> ask for the "
        "lead passenger's full name if unknown -> call book_flight -> confirm with the "
        "confirmation code.\n"
        "Ask for missing information concisely, one short question at a time. Never invent "
        "flights or prices; only use tool results. Structured facts supplied by the calling "
        "agent are reliable."
    )


def build_flight_agent(settings: Settings, service: FlightService | None = None,
                       client: Any = None) -> SpecialistAgent:
    storage = open_storage(settings.database_url, "flight", settings)
    service = service or FlightService(storage.bookings, settings.supplier_delay)
    spec = flight_spec(service)
    if settings.mode == "claude":
        from ..brains.claude_brain import ClaudeToolBrain, ToolContext

        def search(a: dict, ctx: ToolContext) -> list[dict]:
            offers = service.search(a["origin"], a["destination"], a["depart_date"],
                                    int(a["passengers"]), a.get("cabin", "economy"))
            ctx.offers.update({f"{o['flight_id']} {o['depart']}": o for o in offers})
            return offers

        def book(a: dict, ctx: ToolContext) -> dict:
            offer = ctx.offers.get(f"{a['flight_id']} {a['depart']}")
            if offer is None:
                raise ValueError("unknown flight offer; search first and use flight_id + depart "
                                 "from results")
            return ctx.permit.book(service.book, offer, a["passenger_name"])

        brain = ClaudeToolBrain(
            system=_flight_system(), tools=FLIGHT_TOOLS, settings=settings, client=client,
            handlers={
                "search_flights": search,
                "book_flight": book,
            },
            booking_tools={"book_flight"},
        )
        key_by = "context"
    else:
        brain, key_by = SlotFillingBrain(spec), "task"
    return SpecialistAgent(CARD, brain, key_by=key_by, bookings=service.bookings,
                           booker=service.book, canceller=service.cancel,
                           describe=spec.format_booking, describe_offer=spec.format_option,
                           approval_over=settings.approval_over_usd, storage=storage)
