"""Travel Agent: the orchestrator the user talks to (in-memory engine).

It is an A2A *client* of the Flight and Hotel agents (and is itself a
BaseAgent, so it could be served over A2A too). The orchestration rules live in
``trip_logic`` so the Temporal engine (``travel_a2a.temporal``) can reuse them.
"""
from __future__ import annotations

import asyncio
import json
import threading
from typing import Any

from ..a2a import A2AClient, AgentCard, AgentSkill, BaseAgent, Message, Task, TaskState
from ..config import Settings
from . import trip_logic as tl
from .orchestrator_prompt import orchestrator_system, orchestrator_tools, validate_tool_args
from .trip_logic import RemoteReply, Trip

CARD = AgentCard(
    name="Travel Agent",
    description="Plans a trip end to end by coordinating the Flight Agent and the Hotel Agent, "
                "and answers travel questions through the Help Desk Agent.",
    skills=[AgentSkill(id="plan_trip", name="Plan a trip", tags=["travel", "planning"],
                       description="Book a flight and a matching hotel through specialist agents.",
                       examples=["I need to fly from New York to Paris on Dec 15 and a hotel there"])],
)


class TravelAgent(BaseAgent):
    def __init__(self, settings: Settings, remotes: dict[str, A2AClient], client: Any = None):
        self.card = CARD
        self.settings = settings
        self.remotes = remotes          # {"flight": ..., "hotel": ..., optional "help": ...}
        self._trips: dict[str, Trip] = {}
        self._lock = threading.Lock()
        self._llm = None
        if settings.mode == "claude":
            from ..brains.claude_brain import make_client
            self._llm = client or make_client(settings.model_timeout)

    # ------------------------------------------------------------- public API
    def trip(self, session_id: str) -> Trip:
        with self._lock:
            return self._trips.setdefault(session_id, Trip())

    def chat(self, session_id: str, text: str) -> str:
        trip = self.trip(session_id)
        if trip.done and "new trip" in text.lower():
            with self._lock:
                self._trips[session_id] = Trip()
            return "Sure, let's plan a new trip. Where are you flying?"
        if self.settings.mode == "claude":
            return self._chat_claude(trip, text)
        reply = asyncio.run(tl.mock_turn(trip, text, self._call,
                                         help_desk=tl.HELP in self.remotes))
        return reply + ("\n(Say 'new trip' to start over.)" if trip.done else "")

    def process(self, task: Task, message: Message, turn=None) -> None:  # A2A entry point
        reply = self.chat(task.context_id, message.text)
        done = self.trip(task.context_id).done
        self.respond(task, reply, TaskState.COMPLETED if done else TaskState.INPUT_REQUIRED)

    # ------------------------------------------------------ remote task calls
    def _call_sync(self, agent: str, text: str, data: dict | None, task_id: str | None,
                   context_id: str | None) -> RemoteReply:
        client = self.remotes[agent]
        task = client.send_message(text, data, task_id=task_id, context_id=context_id)
        return RemoteReply.from_task(agent, client.card.name, task)

    async def _call(self, agent, text, data, task_id, context_id) -> RemoteReply:
        return self._call_sync(agent, text, data, task_id, context_id)

    def summary(self, trip: Trip) -> str:
        return tl.summary(trip)

    # ------------------------------------------------------------ claude mode
    def _tools(self) -> list[dict]:
        return orchestrator_tools(list(self.remotes))

    def _system(self) -> str:
        return orchestrator_system({key: c.card.to_dict() for key, c in self.remotes.items()})

    def _handle_tool(self, trip: Trip, args: dict[str, Any]) -> dict[str, Any]:
        agent, message, data, new_task = validate_tool_args(args, self.remotes)
        task_id, context_id = tl.target_for(trip, agent, new_task)
        r = self._call_sync(agent, message, data, task_id, context_id)
        tl.record(trip, r)
        return {"agent": agent, "task_id": r.task_id, "state": r.state,
                "reply": r.reply, "artifacts": r.artifacts}

    def _chat_claude(self, trip: Trip, text: str) -> str:
        from ..brains.claude_brain import MAX_STEPS, create_message, text_of
        trip.history.append({"role": "user", "content": text})
        response = None
        for _ in range(MAX_STEPS):
            response = create_message(self._llm, self.settings, system=self._system(),
                                      tools=self._tools(), messages=trip.history)
            trip.history.append({"role": "assistant", "content": response.content})
            if response.stop_reason == "refusal":
                return "Sorry, I can't help with that request."
            if response.stop_reason == "pause_turn":
                continue
            if response.stop_reason != "tool_use":
                break
            results = []
            for block in response.content:
                if block.type != "tool_use":
                    continue
                try:
                    out = self._handle_tool(trip, dict(block.input))
                    results.append({"type": "tool_result", "tool_use_id": block.id,
                                    "content": json.dumps(out)})
                except Exception as e:  # report remote/protocol errors to the model
                    results.append({"type": "tool_result", "tool_use_id": block.id,
                                    "content": f"Error: {e}", "is_error": True})
            trip.history.append({"role": "user", "content": results})
        if "flight" in trip.bookings and ("hotel" in trip.bookings or trip.want_hotel is False):
            trip.phase = "done"
        return text_of(response) if response is not None else ""
