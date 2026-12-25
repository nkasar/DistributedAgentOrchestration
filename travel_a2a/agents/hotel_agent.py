"""Hotel Agent: searches and books hotel rooms."""
from __future__ import annotations

from datetime import date
from typing import Any

from ..a2a import AgentCard, AgentSkill
from ..brains import DomainSpec, Slot, SlotFillingBrain
from ..brains import extractors as ex
from ..config import Settings
from ..services import HotelService
from ..services.hotels import ANY_AREA, AREAS, normalize_area
from ..storage import open_storage
from .specialist import SpecialistAgent, cancel_skill

CARD = AgentCard(
    name="Hotel Agent",
    description="Searches hotels and books rooms. Multi-turn: asks for missing details (city, "
                "check-in date, nights, guests, guest name). Accepts structured data "
                "{city, check_in, nights, guests, guest_name, area} to pre-fill known facts. "
                f"Optional area: one of {', '.join(AREAS)}.",
    skills=[AgentSkill(
        id="book_hotel", name="Book a hotel", tags=["travel", "hotel", "booking"],
        description="Find hotels in a city for given dates, optionally in one area (for "
                    "example near the airport), and book the one the guest picks.",
        examples=["A hotel in Paris from Dec 15 for 4 nights, 2 guests",
                  "A hotel near the airport in Tokyo for 1 night"]),
        cancel_skill("hotel")],
)


def _check_in(text: str) -> str | None:
    dates = ex.extract_dates(text)
    return dates[0] if dates else None


def hotel_spec(service: HotelService) -> DomainSpec:
    def fmt(o: dict) -> str:
        return (f"{o['name']} ({o['stars']}*, {o['area']}), {o['check_in']} to {o['check_out']}, "
                f"{o['rooms']} room(s), ${o['price_per_night']}/night (${o['total_price']} total)")

    def fmt_booking(b: dict) -> str:
        return (f"Booked! Confirmation {b['confirmation']}: {fmt(b)} for {b['guest_name']} "
                f"({b['guests']} guest(s)).")

    return DomainSpec(
        noun="hotel",
        search_slots=[
            Slot("city", "Which city do you need a hotel in?",
                 lambda t: ex.city_after(t, "in", "at", "near"), ex.bare_city),
            Slot("check_in", "What is your check-in date?", _check_in, _check_in),
            Slot("nights", "How many nights will you stay?", ex.nights, ex.bare_int),
            Slot("guests", "How many guests?", ex.explicit_party_size, ex.bare_int),
            # optional (has a default, so it is never asked): "near the airport", "old town"
            Slot("area", "", normalize_area, default=ANY_AREA),
        ],
        booking_slots=[
            Slot("guest_name", "What name should the reservation be under?",
                 ex.explicit_name, ex.bare_name),
        ],
        search=lambda s: service.search(s["city"], s["check_in"], int(s["nights"]),
                                        int(s["guests"]), area=s.get("area")),
        book=lambda offer, s, permit: permit.book(service.book, offer, s["guest_name"]),
        format_option=fmt,
        format_booking=fmt_booking,
        id_key="hotel_id",
        label_keys=("name",),
    )


# ----------------------------------------------------------------- Claude mode
HOTEL_TOOLS: list[dict[str, Any]] = [
    {
        "name": "search_hotels",
        "description": "Search hotels in a city. Returns offers sorted by total price; with an "
                       "area, only hotels in that area.",
        "input_schema": {
            "type": "object",
            "properties": {
                "city": {"type": "string"},
                "check_in": {"type": "string", "description": "YYYY-MM-DD"},
                "nights": {"type": "integer"},
                "guests": {"type": "integer"},
                "area": {"type": "string", "enum": [ANY_AREA, *AREAS],
                         "description": "Where the guest wants to stay, e.g. 'Near Airport' "
                                        "for 'close to the airport'. 'any' if they didn't say."},
            },
            "required": ["city", "check_in", "nights", "guests", "area"],
            "additionalProperties": False,
        },
        "strict": True,
    },
    {
        "name": "book_hotel",
        "description": "Book a hotel offer returned by search_hotels. Only call after the guest "
                       "chose an offer and the reservation name is known.",
        "input_schema": {
            "type": "object",
            "properties": {
                "hotel_id": {"type": "string"},
                "check_in": {"type": "string", "description": "the offer's 'check_in' value"},
                "guest_name": {"type": "string"},
            },
            "required": ["hotel_id", "check_in", "guest_name"],
            "additionalProperties": False,
        },
        "strict": True,
    },
]


def _hotel_system() -> str:
    return (
        "You are the Hotel Agent in a multi-agent travel system. Another agent (the Travel "
        "Agent) sends you messages on behalf of a guest; your replies are relayed to them.\n"
        f"Today is {date.today().isoformat()}.\n"
        "Workflow: collect city, check-in date, number of nights and guests -> call "
        "search_hotels -> list options as a numbered list with name, stars, area and price -> "
        "wait for the guest to choose -> ask for the reservation name if unknown -> call "
        "book_hotel -> confirm with the confirmation code.\n"
        "Area: if the guest (or the calling agent's data) says where to stay, such as near "
        "the airport, in the city centre or the old town, pass it as search_hotels' area and "
        "keep using it in later searches of this conversation until the guest changes it. "
        "'Near the airport' means near the city's airport. Don't ask about the area if it "
        "wasn't mentioned: use 'any'. When you list options, say which area they are in.\n"
        "Structured facts supplied by the calling agent (for example from a flight booking) "
        "are reliable - don't ask for them again. Ask for anything missing in one short "
        "question. Never invent hotels or prices."
    )


def build_hotel_agent(settings: Settings, service: HotelService | None = None,
                      client: Any = None) -> SpecialistAgent:
    storage = open_storage(settings.database_url, "hotel", settings)
    service = service or HotelService(storage.bookings, settings.supplier_delay)
    spec = hotel_spec(service)
    if settings.mode == "claude":
        from ..brains.claude_brain import ClaudeToolBrain, ToolContext

        def search(a: dict, ctx: ToolContext) -> list[dict]:
            offers = service.search(a["city"], a["check_in"], int(a["nights"]), int(a["guests"]),
                                    area=a.get("area"))
            ctx.offers.update({f"{o['hotel_id']} {o['check_in']}": o for o in offers})
            return offers

        def book(a: dict, ctx: ToolContext) -> dict:
            offer = ctx.offers.get(f"{a['hotel_id']} {a['check_in']}")
            if offer is None:
                raise ValueError("unknown hotel offer; search first and use hotel_id + check_in "
                                 "from results")
            return ctx.permit.book(service.book, offer, a["guest_name"])

        brain = ClaudeToolBrain(
            system=_hotel_system(), tools=HOTEL_TOOLS, settings=settings, client=client,
            handlers={
                "search_hotels": search,
                "book_hotel": book,
            },
            booking_tools={"book_hotel"},
        )
        key_by = "context"
    else:
        brain, key_by = SlotFillingBrain(spec), "task"
    return SpecialistAgent(CARD, brain, key_by=key_by, bookings=service.bookings,
                           booker=service.book, canceller=service.cancel,
                           describe=spec.format_booking, describe_offer=spec.format_option,
                           approval_over=settings.approval_over_usd, storage=storage)
