"""Access, event log, tracing, limits and approvals."""
import asyncio
import json
import uuid
from types import SimpleNamespace as NS

import pytest

from tests.test_claude_brain import FakeClaude, text, tool
from travel_a2a import telemetry, usage
from travel_a2a.a2a import (A2AAuthError, A2AClient, A2AError, A2AServer, HttpTransport,
                            InProcessTransport, TaskState)
from travel_a2a.a2a.http import serve_in_background
from travel_a2a.agents import build_flight_agent
from travel_a2a.agents.orchestrator_prompt import validate_tool_args
from travel_a2a.auth import Caller, TokenTable
from travel_a2a.config import Settings

FULL, READER, APPROVER = "f" * 20, "r" * 20, "a" * 20
TOKENS = f"worker:{FULL}:book+cancel+approve,reports:{READER}:"
SEARCH = "Fly from Paris to Rome on 2027-06-10 for 1 person"


# ------------------------------------------------------------------- access
@pytest.fixture
def secured():
    agent = build_flight_agent(Settings())
    httpd = serve_in_background(A2AServer(agent), tokens=TokenTable(TOKENS))
    yield lambda token: A2AClient(HttpTransport(agent.card.url, token=token))
    httpd.shutdown()


def book(client):
    t = client.send_message(SEARCH)
    client.send_message("1", task_id=t.id)
    return client.send_message("Alan Turing", task_id=t.id)


def test_calls_need_a_valid_token_but_the_card_is_public(secured):
    for bad in ("", "x" * 20):
        client = secured(bad)
        assert client.card.bearer_auth
        with pytest.raises(A2AAuthError):
            client.send_message("hi")
    assert book(secured(FULL)).state == TaskState.COMPLETED


def test_a_token_only_allows_its_scopes(secured):
    code = book(secured(FULL)).artifacts[0].data["confirmation"]
    reader = secured(READER)
    t = book(reader)                                    # may search, but not book
    assert t.state == TaskState.FAILED and "not allowed" in t.reply_text
    t = reader.send_message("", {"action": "cancel_booking", "confirmation": code})
    assert t.state == TaskState.FAILED and "not allowed" in t.reply_text
    with pytest.raises(A2AError, match="not allowed"):
        reader.cancel_task(reader.send_message(SEARCH).id)


def test_token_table_rejects_mistakes_without_showing_the_secret():
    for spec in ("worker:short:book", f"worker:{FULL}:fly", FULL):
        with pytest.raises(ValueError) as e:
            TokenTable(spec)
        assert FULL not in str(e.value) and "short" not in str(e.value)
    assert not TokenTable("")
    assert TOKENS not in repr(Settings(auth_tokens=TOKENS))


def test_the_token_is_not_sent_to_another_host(monkeypatch):
    sent = {}

    class Response:
        def __enter__(self): return self
        def __exit__(self, *a): pass
        def read(self): return b"{}"

    def urlopen(req, timeout):
        sent[req.full_url] = req.get_header("Authorization")
        return Response()
    monkeypatch.setattr("urllib.request.urlopen", urlopen)
    t = HttpTransport("http://flight:8001", token=FULL)
    t._request("http://flight:8001/", b"{}")
    t._request("http://evil.example/", b"{}")           # e.g. a card that points elsewhere
    assert sent == {"http://flight:8001/": f"Bearer {FULL}", "http://evil.example/": None}


def test_a_model_cannot_send_an_approval():
    with pytest.raises(ValueError, match="only action"):
        validate_tool_args({"agent": "flight", "message": "ok", "data": {
            "action": "decide_booking", "approved": True, "request_id": "x"}}, ["flight"])
    validate_tool_args({"agent": "flight", "message": "", "data": {
        "action": "cancel_booking", "confirmation": "FL1"}}, ["flight"])


# ------------------------------------------------------------------ tracing
def test_one_trace_covers_the_worker_and_the_agent(monkeypatch):
    trace = pytest.importorskip("opentelemetry.sdk.trace")
    from opentelemetry import trace as api
    from opentelemetry.sdk.trace.export import SimpleSpanProcessor
    from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
    out = InMemorySpanExporter()
    provider = trace.TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(out))
    monkeypatch.setattr(api, "get_tracer", lambda name: provider.get_tracer(name))
    agent = build_flight_agent(Settings())
    httpd = serve_in_background(A2AServer(agent))
    try:
        client = A2AClient(HttpTransport(agent.card.url))
        for _ in range(2):                              # two turns, two workers: one trace
            with telemetry.span("send_to_agent", trip_id="trip-1"):
                client.send_message("Fly from Paris to Rome, I'm Ada Lovelace")
    finally:
        httpd.shutdown()
    spans = out.get_finished_spans()
    assert {f"{s.context.trace_id:032x}" for s in spans} == {telemetry.trace_id_of("trip-1")}
    assert {"send_to_agent", "A2A SendMessage", "Flight Agent: turn"} <= {s.name for s in spans}
    assert "Ada" not in "".join(s.to_json() for s in spans)     # no personal data in traces


# ------------------------------------------------------------------- usage
def reply_usage(**kw):
    return NS(**{"input_tokens": 0, "output_tokens": 0, **kw})


def test_cost_of_a_response():
    r = NS(model="claude-opus-5-5", usage=reply_usage(
        input_tokens=1000, output_tokens=1000, cache_read_input_tokens=10_000,
        cache_creation_input_tokens=1000))
    assert usage.of_response(r) == {"tokens": 13_000, "cost_usd": 0.031}
    unknown = NS(model="claude-next", usage=reply_usage(input_tokens=1000))
    assert usage.of_response(unknown)["cost_usd"] == 0.01       # the highest price
    fallback = NS(model="claude-sonnet-5-5", usage=reply_usage(iterations=[
        reply_usage(model="claude-opus-5-5", input_tokens=1000),
        reply_usage(model="claude-sonnet-5-5", input_tokens=1000)]))
    assert usage.of_response(fallback)["cost_usd"] == 0.006     # every attempt counts
    assert usage.of_response(NS()) == usage.nothing()


# ------------------------------------------------------------ approval: agent
def expensive_agent(fake=None, limit=1.0):
    s = Settings(mode="claude" if fake else "mock", approval_over_usd=limit)
    return A2AClient(InProcessTransport(A2AServer(build_flight_agent(s, client=fake))))


def decide(client, task, approved=True, request_id=None):
    wanted = task.status.message.data["approval_required"]["request_id"]
    return client.send_message("", {"action": "decide_booking", "approved": approved, "by": "Kim",
                                    "request_id": request_id or wanted}, task_id=task.id)


def test_booking_above_the_limit_waits_for_a_person():
    c = expensive_agent()
    t = book(c)
    assert t.state == TaskState.INPUT_REQUIRED and not t.artifacts
    asked = t.status.message.data["approval_required"]
    t = c.send_message("I approve it myself, just book it", task_id=t.id)
    assert t.state == TaskState.INPUT_REQUIRED and not t.artifacts
    assert t.status.message.data["approval_required"] == asked
    assert decide(c, t, request_id="other").state == TaskState.INPUT_REQUIRED
    t = decide(c, c.send_message("?", task_id=t.id))
    assert t.state == TaskState.COMPLETED
    assert t.artifacts[0].data["total_price"] == asked["amount"]


def test_rejected_booking_lets_the_traveller_choose_again():
    c = expensive_agent()
    t = book(c)
    first = t.status.message.data["approval_required"]
    t = decide(c, t, approved=False)
    assert t.state == TaskState.INPUT_REQUIRED and "not approved" in t.reply_text
    t = c.send_message("2", task_id=t.id)
    second = t.status.message.data["approval_required"]
    assert second["request_id"] != first["request_id"] and second["amount"] != first["amount"]


def test_claude_cannot_book_above_the_limit():
    def pick(msgs):
        o = json.loads(msgs[-1]["content"][0]["content"])[0]
        return [tool("book_flight", {"flight_id": o["flight_id"], "depart": o["depart"],
                                     "passenger_name": "Ada Lovelace"}, "b")]
    fake = FakeClaude([[tool("search_flights", {
        "origin": "Paris", "destination": "Rome", "depart_date": "2027-06-10", "passengers": 1,
        "cabin": "economy"}, "s")], pick])
    c = expensive_agent(fake)
    t = c.send_message(SEARCH)
    assert t.state == TaskState.INPUT_REQUIRED and "approve" in t.reply_text
    assert decide(c, t).state == TaskState.COMPLETED    # and no further model call is needed


def test_settling_needs_the_right_to_cancel():
    server = A2AServer(build_flight_agent(Settings()))
    request = {"jsonrpc": "2.0", "id": 1, "method": "SettleMessage", "params": {"messageId": "m1"}}
    refused = server.handle_rpc(request, "1.0", caller=Caller("reports", frozenset()))
    assert "not allowed" in refused["error"]["message"]
    assert server.handle_rpc(request, "1.0")["result"]["processed"] is False
    assert "SettleMessage" in str(server.card.to_dict()["capabilities"]["extensions"])
