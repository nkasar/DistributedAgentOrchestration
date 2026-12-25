"""Exercise the Claude tool-use loop with a fake Anthropic client (no network)."""
import json
from types import SimpleNamespace as NS

from travel_a2a.a2a import A2AClient, A2AServer, InProcessTransport, TaskState
from travel_a2a.agents import build_flight_agent
from travel_a2a.config import Settings


def text(t):
    return NS(type="text", text=t)


def tool(name, args, id_):
    return NS(type="tool_use", name=name, input=args, id=id_)


class FakeClaude:
    """Scripted model: each call pops the next step; a step may inspect messages."""

    def __init__(self, steps):
        self.steps = list(steps)
        self.calls = []
        self.beta = NS(messages=NS(create=self._create))
        self.messages = NS(create=self._create)

    def _create(self, **kwargs):
        self.calls.append({**kwargs, "n_messages": len(kwargs["messages"])})
        step = self.steps.pop(0)
        content = step(kwargs["messages"]) if callable(step) else step
        stop = "tool_use" if any(b.type == "tool_use" for b in content) else "end_turn"
        return NS(content=content, stop_reason=stop)


def last_tool_output(messages):
    return json.loads(messages[-1]["content"][0]["content"])


def test_claude_brain_multi_turn_booking():
    fake = FakeClaude([
        [tool("search_flights", {"origin": "Boston", "destination": "Rome", "depart_date": "2026-12-01",
                                 "passengers": 1, "cabin": "economy"}, "t1")],
        lambda msgs: [text("Options: 1. " + last_tool_output(msgs)[0]["flight_id"] + ". Which one?")],
        # turn 2: user picks option 1 and gives a name -> model books it
        lambda msgs: [tool("book_flight", {
            "flight_id": json.loads(msgs[2]["content"][0]["content"])[0]["flight_id"],
            "depart": json.loads(msgs[2]["content"][0]["content"])[0]["depart"],
            "passenger_name": "Ada Lovelace"}, "t2")],
        lambda msgs: [text("Booked: " + last_tool_output(msgs)["confirmation"])],
    ])
    agent = build_flight_agent(Settings(mode="claude"), client=fake)
    c = A2AClient(InProcessTransport(A2AServer(agent)))

    t = c.send_message("Boston to Rome on Dec 1, one person")
    assert t.state == TaskState.INPUT_REQUIRED and "Which one" in t.reply_text
    t = c.send_message("Option 1, Ada Lovelace", task_id=t.id)
    assert t.state == TaskState.COMPLETED
    assert t.artifacts[0].data["passenger_name"] == "Ada Lovelace"

    call = fake.calls[0]
    assert call["model"] == "claude-opus-5-5"
    assert call["fallbacks"] == "default" and "server-side-fallback-2026-07-01" in call["betas"]
    assert {t_["name"] for t_ in call["tools"]} == {"search_flights", "book_flight"}
    # history carries over between turns of the same context
    # turn 1 = user, assistant(tool_use), user(tool_result), assistant(text); turn 2 adds the user msg
    assert fake.calls[2]["n_messages"] == 5


def test_tool_errors_are_reported_to_the_model():
    fake = FakeClaude([
        [tool("book_flight", {"flight_id": "XX1", "depart": "2026-01-01T00:00",
                              "passenger_name": "A"}, "t1")],
        lambda msgs: [text("That failed: " + msgs[-1]["content"][0]["content"])],
    ])
    agent = build_flight_agent(Settings(mode="claude"), client=fake)
    t = A2AClient(InProcessTransport(A2AServer(agent))).send_message("book XX1")
    assert t.state == TaskState.INPUT_REQUIRED and "unknown flight offer" in t.reply_text
