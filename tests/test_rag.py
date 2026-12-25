"""RAG help desk: loaders, Qdrant knowledge base, Help Desk Agent, routing.

Runs offline: an in-memory Qdrant collection and a small hashing "embedding" (bag of
words) instead of the FastEmbed model, and a fake LLM instead of Sonnet.
"""
import asyncio
import hashlib
import math
import re
import uuid

import pytest

pytest.importorskip("langchain_qdrant")

from langchain_core.documents import Document  # noqa: E402
from langchain_core.embeddings import Embeddings  # noqa: E402
from langchain_core.messages import AIMessage  # noqa: E402
from langchain_core.runnables import RunnableLambda  # noqa: E402

from travel_a2a.a2a import A2AClient, A2AServer, InProcessTransport, TaskState  # noqa: E402
from travel_a2a.agents import TravelAgent, build_flight_agent, build_hotel_agent  # noqa: E402
from travel_a2a.agents.help_agent import HelpAgent, retrieval_query  # noqa: E402
from travel_a2a.brains import extractors as ex  # noqa: E402
from travel_a2a.config import Settings  # noqa: E402
from travel_a2a.events import EventHub, TokenStream, progress_listener  # noqa: E402
from travel_a2a.rag.loaders import _sections, chunk_documents, load_help_guides  # noqa: E402
from travel_a2a.rag.store import KnowledgeBase, ingest  # noqa: E402
from travel_a2a.storage import MemoryStorage  # noqa: E402


class HashEmbeddings(Embeddings):
    """Bag-of-words hashed into 512 dims: similar wording -> similar vectors."""
    DIM = 512
    STOP = {"the", "a", "an", "and", "or", "of", "to", "in", "on", "for", "is", "are", "i",
            "do", "can", "my", "what", "how", "you", "it", "be", "with", "at", "by", "your"}

    def _vec(self, text):
        v = [0.0] * self.DIM
        for w in re.findall(r"[a-z]+", text.lower()):
            if w not in self.STOP:
                v[int(hashlib.md5(w.encode()).hexdigest(), 16) % self.DIM] += 1.0
        n = math.sqrt(sum(x * x for x in v)) or 1.0
        return [x / n for x in v]

    def embed_documents(self, texts):
        return [self._vec(t) for t in texts]

    def embed_query(self, text):
        return self._vec(text)


PARIS = Document(page_content="Paris: the Louvre museum, the Eiffel Tower and Montmartre are "
                              "the sights everyone should see. Book museum tickets online to "
                              "skip the queues, and visit the Eiffel Tower at sunset.",
                 metadata={"source": "wikivoyage", "source_id": "wikivoyage:Paris", "title": "Paris",
                           "section": "See", "url": "https://en.wikivoyage.org/wiki/Paris",
                           "license": "CC BY-SA 4.0"})


@pytest.fixture(scope="module")
def kb():
    base = KnowledgeBase(HashEmbeddings(), path=None, collection=f"t{uuid.uuid4().hex[:6]}")
    ingest(base, load_help_guides() + [PARIS])
    yield base
    base.close()


# ------------------------------------------------------------------ loaders
def test_help_guides_load_with_metadata():
    docs = load_help_guides()
    assert {d.metadata["source_id"] for d in docs} >= {"guide:baggage", "guide:changes-and-cancellations"}
    bag = [d for d in docs if d.metadata["section"] == "Checked baggage"][0]
    assert "23 kg" in bag.page_content and bag.metadata["title"] == "Baggage allowance"


def test_chunks_get_header_and_stable_numbers():
    long = Document(page_content="word " * 900, metadata={"source_id": "x", "title": "T", "section": "S"})
    chunks = chunk_documents([long], chunk_size=500, chunk_overlap=50)
    assert len(chunks) > 3
    assert [c.metadata["chunk"] for c in chunks] == list(range(len(chunks)))
    assert all(c.page_content.startswith("T > S\n") for c in chunks)


def test_wikivoyage_sections_split():
    text = "Intro text.\n\n== Understand ==\nAbout it.\n\n=== History ===\nOld.\n\n== See ==\nSights."
    assert list(_sections(text)) == [("Overview", "Intro text."), ("Understand", "About it."),
                                     ("Understand: History", "Old."), ("See", "Sights.")]


# --------------------------------------------------------------- vector store
def test_reingest_replaces_a_source_instead_of_duplicating(kb):
    before = kb.count()
    ingest(kb, load_help_guides())
    assert kb.count() == before
    tmp = Document(page_content="a b c " * 400, metadata={"source": "t", "source_id": "tmp",
                                                         "title": "Tmp", "section": "x"})
    ingest(kb, [tmp])
    assert kb.sources()["tmp"] > 1
    ingest(kb, [Document(page_content="short", metadata=tmp.metadata)])
    assert kb.sources()["tmp"] == 1


def test_retrieval_finds_the_right_guide(kb):
    top = kb.search("how many checked bags are included in economy baggage", k=2)
    assert top[0].metadata["source_id"] == "guide:baggage"
    top = kb.search("cancel a booking with the confirmation code", k=2)
    assert top[0].metadata["source_id"] == "guide:changes-and-cancellations"


# ---------------------------------------------------------------- help agent
def ask(agent, text, data=None, context_id=None):
    client = A2AClient(InProcessTransport(A2AServer(agent)))
    return client.send_message(text, data, context_id=context_id)


def test_help_agent_extractive_answer_over_a2a(kb):
    task = ask(HelpAgent(lambda: kb), "How many checked bags in economy?")
    assert task.state == TaskState.COMPLETED
    assert "23 kg" in task.reply_text and "[1]" in task.reply_text
    answer = task.artifacts[0].data
    assert answer["mode"] == "extractive"
    assert answer["sources"][0]["title"] == "Baggage allowance"
    assert task.status.message.data["sources"] == answer["sources"]   # data part too


def test_help_agent_uses_llm_with_sources_and_history(kb):
    seen = []

    def fake_sonnet(prompt_value):
        seen.append(prompt_value.to_messages())
        return AIMessage("Economy includes one checked bag of 23 kg [1].")

    agent = HelpAgent(lambda: kb, llm_factory=lambda: RunnableLambda(fake_sonnet))
    agent.storage = MemoryStorage()     # ask() makes a new server each time
    task = ask(agent, "How many checked bags in economy?", context_id="ctx-1")
    assert task.artifacts[0].data["mode"] == "llm"
    assert task.reply_text == "Economy includes one checked bag of 23 kg [1]."
    system, human = seen[0][0].content, seen[0][-1].content
    assert "ONLY the numbered sources" in system
    assert "[1] Baggage allowance > Checked baggage (help guide)" in human
    ask(agent, "And in business?", context_id="ctx-1")
    assert len(seen[1]) == 4   # system, previous question, previous answer, new question


def test_help_agent_falls_back_when_llm_fails(kb):
    def broken(_):
        raise RuntimeError("no API key")
    task = ask(HelpAgent(lambda: kb, llm_factory=lambda: RunnableLambda(broken)),
               "Can small pets like dogs travel in the cabin?")
    assert task.artifacts[0].data["mode"] == "extractive" and "8 kg" in task.reply_text


# ----------------------------------------------------------------- streaming
PIECES = ["Economy ", "includes ", "23 kg ", "[1]."]


class FakeStreamingChain:
    """Stands in for prompt | Sonnet | parser: yields text pieces, optionally failing midway."""

    def __init__(self, fail_after=None):
        self.fail_after = fail_after

    def stream(self, inputs):
        for i, piece in enumerate(PIECES):
            if i == self.fail_after:
                raise RuntimeError("connection lost")
            yield piece


def streaming_agent(kb, fail_after=None):
    agent = HelpAgent(lambda: kb, llm_factory=lambda: None)
    agent._chain = FakeStreamingChain(fail_after)
    return agent


@pytest.fixture
def progress():
    events = []
    token = progress_listener.set(events.append)
    yield events
    progress_listener.reset(token)


def test_help_agent_streams_steps_sources_and_tokens(kb, progress, monkeypatch):
    monkeypatch.setattr(TokenStream.__init__, "__defaults__", (0.0,))   # no batching
    task = ask(streaming_agent(kb), "How many checked bags in economy?")
    assert [e.get("step") or e["type"] for e in progress] \
        == ["retrieve", "help_sources", "generate"] + ["help_token"] * 4
    assert {e["run"] for e in progress} == {task.id}
    tokens = [e for e in progress if e["type"] == "help_token"]
    assert [e["text"] for e in tokens] == PIECES and [e["seq"] for e in tokens] == [0, 1, 2, 3]
    assert task.reply_text == "".join(PIECES)              # the task has the whole answer
    assert task.artifacts[0].data["mode"] == "llm"
    sources = next(e["sources"] for e in progress if e["type"] == "help_sources")
    assert sources == task.artifacts[0].data["sources"]


def test_tokens_are_batched_but_the_first_is_immediate(progress):
    stream = TokenStream("r", interval=60)
    for piece in PIECES:
        stream.add(piece)
    assert [e["text"] for e in progress] == ["Economy "]
    stream.flush()
    assert [e["text"] for e in progress] == ["Economy ", "includes 23 kg [1]."]


@pytest.mark.parametrize("fail_after", [0, 2])
def test_stream_that_breaks_falls_back_to_quotes(kb, progress, fail_after):
    task = ask(streaming_agent(kb, fail_after), "How many checked bags in economy?")
    assert progress[-1]["step"] == "quote"                 # tells a UI to drop the partial text
    assert task.artifacts[0].data["mode"] == "extractive"
    assert task.reply_text.startswith("Here is what I found") and "Economy includes" not in task.reply_text


def test_empty_llm_answer_falls_back_to_quotes(kb):
    agent = HelpAgent(lambda: kb, llm_factory=lambda: RunnableLambda(lambda _: AIMessage("")))
    assert ask(agent, "How many checked bags in economy?").artifacts[0].data["mode"] == "extractive"


def test_broken_or_missing_listener_does_not_break_answers(kb):
    assert ask(streaming_agent(kb), "How many checked bags?").reply_text == "".join(PIECES)

    def broken(_):
        raise OSError("browser gone")
    token = progress_listener.set(broken)
    try:
        assert ask(streaming_agent(kb), "How many checked bags?").reply_text == "".join(PIECES)
    finally:
        progress_listener.reset(token)


def test_transient_events_reach_browsers_but_not_the_backlog():
    async def scenario():
        hub = EventHub()
        hub.bind(asyncio.get_running_loop())
        hub.emit("t", {"type": "user", "text": "hi"})
        agen = hub.subscribe("t")
        assert (await agen.__anext__())["type"] == "user"
        nxt = asyncio.ensure_future(agen.__anext__())
        await asyncio.sleep(0)
        hub.emit("t", {"type": "help_token", "text": "x", "transient": True})
        assert (await asyncio.wait_for(nxt, 2))["type"] == "help_token"
        assert [e["type"] for e in hub.history("t")] == ["user"]
        await agen.aclose()
    asyncio.run(scenario())


def test_retrieval_query_uses_trip_destination():
    assert retrieval_query("What should I see there?", {"destination": "Paris"}, []) \
        == "What should I see there? (Paris)"
    assert retrieval_query("How heavy can my bag be?", {"destination": "Paris"}, []) \
        == "How heavy can my bag be?"


# ------------------------------------------------------------------- routing
def test_question_detection():
    assert ex.is_help_question("How much luggage can I take?")
    assert ex.is_help_question("do I need a visa for Tokyo")
    assert not ex.is_help_question("Fly from Paris to Rome on May 3")
    assert not ex.is_help_question("Can you book a hotel in Rome?")
    # while a specialist waits for an answer, only help-topic questions are diverted
    assert not ex.is_help_question("which one is nonstop?", mid_booking=True)
    assert ex.is_help_question("is a carry-on bag included?", mid_booking=True)
    assert ex.confirmation_codes("please cancel fl6133b2 and HT0DF610") == ["FL6133B2", "HT0DF610"]


def travel_agent(kb):
    settings = Settings(mode="mock")

    def client(agent):
        return A2AClient(InProcessTransport(A2AServer(agent)), caller="Travel Agent")
    return TravelAgent(settings, {"flight": client(build_flight_agent(settings)),
                                  "hotel": client(build_hotel_agent(settings)),
                                  "help": client(HelpAgent(lambda: kb))})


def test_travel_agent_routes_questions_mid_booking_and_resumes(kb):
    travel = travel_agent(kb)
    r = travel.chat("s", "Fly from New York to Paris on December 15 for 2 people")
    assert "[Flight Agent]" in r
    # (the test embedder only matches exact words; the real model also maps luggage->baggage)
    r = travel.chat("s", "How many checked baggage bags are included?")
    assert "[Help Desk Agent]" in r and "23 kg" in r
    assert "Sources:" in r and "Baggage allowance" in r
    assert "flight booking is still waiting" in r
    r = travel.chat("s", "the cheapest")                      # the flight task continues
    assert "[Flight Agent]" in r and "name" in r.lower()
    r = travel.chat("s", "Ada Lovelace")
    assert "Booked" in r
    trip = travel.trip("s")
    assert "help" not in trip.bookings                     # answers are not bookings

    # destination question after booking: the trip facts travel as an A2A data part
    r = travel.chat("s", "What should I see there?")
    assert "Louvre" in r


def test_cancel_a_confirmed_booking_by_code(kb):
    travel = travel_agent(kb)
    for t in ("From London to Tokyo on 2026-12-03, just me", "1", "Grace Hopper"):
        travel.chat("c", t)
    code = travel.trip("c").bookings["flight"]["confirmation"]
    r = travel.chat("c", f"Please cancel {code}")
    assert f"Booking {code} is canceled" in r
    trip = travel.trip("c")
    assert "flight" not in trip.bookings and trip.canceled["flight"]["status"] == "canceled"
    assert trip.done                                         # nothing left to add a hotel to


def test_temporal_workflow_routes_questions_and_replays(kb):
    pytest.importorskip("temporalio")
    from temporalio.testing import WorkflowEnvironment
    from temporalio.worker import Replayer

    from travel_a2a.temporal import TripWorkflow
    from travel_a2a.temporal.cli import start_trip
    from travel_a2a.temporal.worker import build_remotes, make_worker

    async def scenario():
        async with await WorkflowEnvironment.start_local() as env:
            remotes = build_remotes(Settings())
            remotes["help"] = A2AClient(InProcessTransport(A2AServer(HelpAgent(lambda: kb))),
                                        caller="TripWorkflow")
            emitted = []

            class Sink:
                def emit(self, trip_id, event):
                    emitted.append((trip_id, event))
            handle = await start_trip(env.client, f"rag-{uuid.uuid4().hex[:6]}", 1800,
                                      task_queue="test-rag")
            async with make_worker(env.client, remotes, "test-rag", sink=Sink()):
                await handle.execute_update(TripWorkflow.chat,
                                            "Fly from New York to Paris on December 15 for 2 people")
                reply = await handle.execute_update(TripWorkflow.chat, "Do I need an ESTA?")
                assert "[Help Desk Agent]" in reply and "ESTA" in reply
                assert {t for t, _ in emitted} == {handle.id}      # progress of this trip only
                assert [e.get("step") for _, e in emitted] == ["retrieve", None, "quote"]
                assert all(e["transient"] for _, e in emitted)
                status = await handle.query(TripWorkflow.status)
                assert status["remote_tasks"]["help"]["state"] == "TASK_STATE_COMPLETED"
                assert status["remote_tasks"]["flight"]["state"] == "TASK_STATE_INPUT_REQUIRED"
            await Replayer(workflows=[TripWorkflow]).replay_workflow(await handle.fetch_history())
    asyncio.run(scenario())
