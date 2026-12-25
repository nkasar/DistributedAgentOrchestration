"""Help Desk Agent: answers travel questions with RAG, as an A2A agent.

It is a third specialist next to the Flight and Hotel agents. The Travel Agent forwards
general questions ("how much luggage can I take?", "do I need a visa for Tokyo?") as A2A
``SendMessage`` calls, optionally with the trip's details as a data part. The agent
retrieves matching chunks from the knowledge base (LangChain + Qdrant), then answers:

* with Claude Sonnet through a LangChain chain, citing sources as [1], [2] (``--mode
  claude`` or ``A2A_RAG_LLM=sonnet``), or
* offline, by quoting the most relevant passages (default in mock mode; free).

Each question is one task that completes in one call. Follow-up questions in the same A2A
``contextId`` see the previous questions and answers.

While it works, the agent reports ``help_step``, ``help_sources`` and ``help_token`` events
(``events.report_progress``) to a listener in the same process: the web chat or ``main.py
ask``. The A2A task still carries the complete answer.
"""
from __future__ import annotations

import logging
import re
import threading
from typing import TYPE_CHECKING, Any, Callable

from ..a2a import AgentCard, AgentSkill, BaseAgent, Message, Task, TaskState
from ..brains import extractors as ex
from .. import usage
from ..config import Settings
from ..events import TokenStream, report_progress
from ..storage import open_storage

if TYPE_CHECKING:
    from ..storage import Turn

log = logging.getLogger(__name__)

CARD = AgentCard(
    name="Help Desk Agent",
    description="Answers travel questions from the travel service's help guide (baggage, "
                "changes and cancellations, check-in, documents and visas, hotels, special "
                "assistance) and from Wikivoyage destination guides, using retrieval-augmented "
                "generation. Each answer cites its sources. Optional data part: "
                "{\"trip\": {destination, depart_date, ...}} to resolve words like 'there'.",
    skills=[AgentSkill(
        id="answer_question", name="Answer a travel question",
        description="Answer one question; follow-ups in the same context keep the conversation.",
        tags=["travel", "faq", "help", "rag"],
        examples=["How many bags can I check in economy?",
                  "Do I need a visa to visit Tokyo?",
                  "What is there to see in Paris?"])],
)

MAX_HISTORY = 4
_LOCAL_WORDS = re.compile(
    r"\b(there|the city|destination|local|weather|climate|see|visit|do in|things to do|eat|food|"
    r"get around|transport|metro|subway|taxi|safe|neighbou?rhoods?|districts?|airport|currency|"
    r"tipping|language|when to go|best time)\b", re.I)


_FOLLOW_UP = re.compile(r"^\s*(and|also|what about|how about|same for|in|for)\b", re.I)


def retrieval_query(question: str, trip: dict[str, Any], history: list[tuple[str, str]]) -> str:
    query = question
    dest = trip.get("destination")
    if dest and not ex.find_cities(question) and _LOCAL_WORDS.search(question):
        query += f" ({dest})"
    if history and _FOLLOW_UP.match(question):      # "and in business?", "what about pets?"
        query = f"{history[-1][0]} {query}"
    return query


def is_destination_question(query: str) -> bool:
    """Destination questions look in Wikivoyage first; everything else in the help guide."""
    return bool(ex.find_cities(query)) and bool(_LOCAL_WORDS.search(query)) \
        or bool(re.search(r"\b(see|visit|sights?|things to do|neighbou?rhoods?|museums?)\b", query, re.I))


class HelpAgent(BaseAgent):
    def __init__(self, kb_factory: Callable[[], Any], llm_factory: Callable[[], Any] | None = None,
                 top_k: int = 4):
        """``kb_factory`` returns a ``KnowledgeBase``; it is called on the first question so
        building the agent stays cheap (no model download until it is needed)."""
        import copy
        self.card = copy.deepcopy(CARD)
        self._kb_factory = kb_factory
        self._llm_factory = llm_factory
        self._kb = None
        self._chain = None
        self._llm_error: str | None = None
        self.top_k = top_k
        self._lock = threading.Lock()

    # ------------------------------------------------------------- lazy parts
    @property
    def kb(self):
        with self._lock:
            if self._kb is None:
                self._kb = self._kb_factory()
            return self._kb

    def _answer_chain(self):
        if self._llm_factory is None or self._llm_error:
            return None
        with self._lock:
            if self._chain is None:
                from ..rag.answer import build_answer_chain
                try:
                    self._chain = build_answer_chain(self._llm_factory())
                except Exception as e:  # e.g. langchain-anthropic missing, no API key
                    self._llm_error = str(e)
                    log.warning("Help Desk: Sonnet unavailable, using extractive answers: %s", e)
                    return None
            return self._chain

    # ------------------------------------------------------------------- A2A
    def process(self, task: Task, message: Message, turn: Turn) -> None:
        from ..rag.answer import (extractive_answer, format_sources, history_messages,
                                  source_list)
        question = message.text.strip()
        if not question:
            self.respond(task, "What would you like to know?", TaskState.INPUT_REQUIRED)
            return
        trip = message.data.get("trip") if isinstance(message.data.get("trip"), dict) else {}
        turns = turn.session(task.context_id).setdefault("turns", [])
        history = [(q, a) for q, a in turns]

        def step(name: str) -> None:
            report_progress({"type": "help_step", "run": task.id, "step": name})

        step("retrieve")
        query = retrieval_query(question, trip, history)
        # The service's own policies come first for policy questions, Wikivoyage first for
        # destination questions; one passage from the other source is kept as a backup.
        first, second = (("wikivoyage", "help-guide") if is_destination_question(query)
                         else ("help-guide", "wikivoyage"))
        docs = self.kb.search(query, k=self.top_k - 1, source=first) \
            + self.kb.search(query, k=1, source=second)
        if not docs:   # e.g. a knowledge base without source metadata
            docs = self.kb.search(query, k=self.top_k)
        sources = source_list(docs)
        report_progress({"type": "help_sources", "run": task.id, "sources": sources})
        chain = self._answer_chain() if docs else None
        answer, mode = None, "extractive"
        used = usage.nothing()
        if chain is not None:
            step("generate")
            try:
                from langchain_core.callbacks import get_usage_metadata_callback
                with get_usage_metadata_callback() as spent:
                    try:
                        answer = self._stream_answer(task.id, chain, {
                            "question": question, "sources": format_sources(docs),
                            "trip": ", ".join(f"{k}={v}" for k, v in trip.items()) or "none",
                            "history": history_messages(history)})
                    finally:            # tokens count even if the answer broke off
                        used = usage.of_langchain(spent.usage_metadata)
                mode = "llm"
            except Exception as e:  # API errors, even mid-answer: degrade to quoting the sources
                log.warning("Help Desk: Sonnet call failed: %s", e)
        if answer is None:
            step("quote")           # a UI drops any partial answer here
            answer = extractive_answer(question, docs)

        turns.append([question, answer])
        del turns[:-MAX_HISTORY]
        self.respond(task, answer, TaskState.COMPLETED, data={"sources": sources})
        if used["tokens"]:
            task.status.message.metadata = {"usage": used}
        self.add_artifact(task, "answer", {"question": question, "answer": answer,
                                           "sources": sources, "mode": mode})

    @staticmethod
    def _stream_answer(run: str, chain, inputs: dict[str, Any]) -> str:
        """Run the chain, reporting the text as it is written; returns the whole answer."""
        pieces: list[str] = []
        tokens = TokenStream(run)
        for text in chain.stream(inputs):
            pieces.append(text)
            tokens.add(text)
        tokens.flush()
        answer = "".join(pieces)
        if not answer.strip():
            raise ValueError("the model returned no text")
        return answer


# --------------------------------------------------------------------- factory
_SHARED: dict[str, Any] = {}
_SHARED_LOCK = threading.Lock()


def shared_knowledge_base(settings: Settings):
    """One KnowledgeBase per directory and process (embedded Qdrant allows one client per
    directory). On first use with an empty collection, the bundled help guide is ingested
    so the help desk works out of the box; Wikivoyage needs ``python main.py ingest``."""
    from ..rag.loaders import load_help_guides
    from ..rag.store import ingest, open_knowledge_base
    with _SHARED_LOCK:
        kb = _SHARED.get(settings.rag_dir)
        if kb is None:
            import atexit
            kb = open_knowledge_base(settings)
            atexit.register(kb.close)   # flush and release the embedded Qdrant cleanly
            if kb.count() == 0:
                n = ingest(kb, load_help_guides())
                log.info("Help Desk: ingested %d help-guide chunks into %s", n, settings.rag_dir)
            _SHARED[settings.rag_dir] = kb
        return kb


def build_help_agent(settings: Settings, kb_factory: Callable[[], Any] | None = None,
                     llm_factory: Callable[[], Any] | None = None) -> HelpAgent | None:
    """None when RAG is switched off (A2A_RAG=0) or its packages are not installed."""
    from .. import rag
    if kb_factory is None:
        if not settings.rag_enabled or not rag.available():
            return None
        kb_factory = lambda: shared_knowledge_base(settings)  # noqa: E731
    if llm_factory is None and settings.rag_uses_llm:
        from ..rag.answer import make_sonnet
        llm_factory = lambda: make_sonnet(settings)  # noqa: E731
    agent = HelpAgent(kb_factory, llm_factory, top_k=settings.rag_top_k)
    agent.storage = open_storage(settings.database_url, "help")
    return agent
