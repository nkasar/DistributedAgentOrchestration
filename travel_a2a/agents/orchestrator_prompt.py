"""Claude orchestrator prompt + tool, shared by the in-memory and Temporal engines."""
from __future__ import annotations

import json
from typing import Any


def orchestrator_tools(agent_keys: list[str]) -> list[dict[str, Any]]:
    return [{
        "name": "send_to_agent",
        "description": (
            "Send a message to a specialist agent over A2A and get its reply. If that agent's "
            "current task is waiting for input, the message continues the same task; "
            "otherwise a new task is started. Returns the task state, the agent's reply and "
            "any booking artifacts."),
        "input_schema": {
            "type": "object",
            "properties": {
                "agent": {"type": "string", "enum": sorted(agent_keys)},
                "message": {"type": "string",
                            "description": "Natural-language message for the agent"},
                "data": {"type": "object",
                         "description": "Optional structured facts, e.g. {city, check_in, guests, "
                                        "guest_name, area} for the hotel agent"},
                "new_task": {"type": "boolean",
                             "description": "Force a new task instead of continuing the current one"},
            },
            "required": ["agent", "message"],
        },
    }]


def orchestrator_system(cards: dict[str, dict]) -> str:
    help_rule = (
        "- For general travel questions (baggage, fees, cancellations, check-in, visas and "
        "documents, hotels, special assistance, things to know about a destination), ask the "
        "help agent instead of answering from your own knowledge. Pass the trip's known "
        "details as data {trip: {destination, depart_date, ...}} and keep its source "
        "citations like [1] in your reply. After answering, remind the traveller of any "
        "booking question that is still open.\n"
        "- To cancel a confirmed booking, send the flight or hotel agent the data "
        "{action: \"cancel_booking\", confirmation: \"<code>\"} with new_task true.\n"
    ) if "help" in cards else ""
    return (
        "You are the Travel Agent, the only agent the traveller talks to. You book trips "
        "by delegating to specialist agents through the send_to_agent tool. Their Agent "
        "Cards:\n" + json.dumps(cards, indent=1, sort_keys=True) + "\n\n"
        "Rules:\n"
        "- Specialists do the searching and booking; never invent flights, hotels, prices "
        "or confirmation codes.\n"
        "- When a specialist's task is input-required, relay its question or options to the "
        "traveller faithfully (keep numbered options), then pass the traveller's answer back "
        "to the same agent.\n"
        "- Forward everything relevant the traveller already said so the specialist doesn't "
        "ask again.\n"
        "- One message can ask for several things (\"book me a flight to Paris and a hotel "
        "near the airport\"). Handle them one at a time: the flight first, then the hotel. "
        "Remember every request and preference from earlier turns, and don't ask again for "
        "something the traveller already told you.\n"
        "- After a flight is booked, if the traveller wants a hotel, start the hotel task "
        "with data {city: destination, check_in: arrival date YYYY-MM-DD, guests: passengers, "
        "guest_name: passenger name}, plus area when the traveller said where to stay, in any "
        "earlier turn (for example area: \"Near Airport\" for \"a hotel near the airport\"). "
        "Ask the traveller whether they want a hotel if unclear.\n"
        + help_rule +
        "- When everything requested is booked, give a short itinerary with confirmation "
        "codes and the total price."
    )


def validate_tool_args(args: dict[str, Any], agent_keys) -> tuple[str, str, dict | None, bool]:
    agent = args.get("agent")
    if agent not in agent_keys:
        raise ValueError(f"unknown agent {agent!r}; use one of {sorted(agent_keys)}")
    data = args.get("data")
    if data is not None and not isinstance(data, dict):
        raise ValueError("data must be an object")
    if data and data.get("action", "cancel_booking") != "cancel_booking":
        # a model must not be able to approve its own booking
        raise ValueError("the only action you can send is cancel_booking")
    return agent, str(args.get("message", "")), data, bool(args.get("new_task", False))
