"""Turning retrieved chunks into an answer.

* ``build_answer_chain``: a LangChain LCEL chain, prompt | ChatAnthropic (Sonnet) |
  parser. The model must answer only from the numbered sources and cite them as [1].
* ``extractive_answer``: the offline fallback (no API key, no cost): quotes the most
  relevant passages with their sources.
"""
from __future__ import annotations

import re
from typing import Any

from langchain_core.documents import Document
from langchain_core.messages import AIMessage, BaseMessage, HumanMessage
from langchain_core.output_parsers import StrOutputParser
from langchain_core.prompts import ChatPromptTemplate, MessagesPlaceholder

SYSTEM_PROMPT = """\
You are the Help Desk Agent of a travel booking service. Another agent (the Travel \
Agent) forwards travellers' questions to you, and your answer is shown to the traveller.

Answer using ONLY the numbered sources in the user's message. Cite every fact with the \
source number in square brackets, like [1] or [2][3]. If the sources do not answer the \
question, say you don't have that information in the help guide and suggest checking \
with the airline, the hotel or an official government website. Never invent policies, \
prices or rules.

Sources tagged "help guide" are this travel service's own policies; prefer them over \
general travel guides for anything about bookings, fees or baggage. Trip details, when \
given, tell you which destination "there" refers to.

Keep it short: at most about 120 words, plain text, a short list when it helps."""


def describe(doc: Document) -> str:
    m = doc.metadata
    origin = "help guide" if m.get("source") == "help-guide" else f"Wikivoyage, {m.get('license', '')}"
    return f"{m.get('title', '?')} > {m.get('section', '?')} ({origin})"


def format_sources(docs: list[Document]) -> str:
    return "\n\n".join(f"[{i}] {describe(d)}\n{d.page_content}" for i, d in enumerate(docs, 1))


def source_list(docs: list[Document]) -> list[dict[str, Any]]:
    """Citation metadata returned to the caller (index matches the [n] in the answer)."""
    return [{"n": i, "title": d.metadata.get("title"), "section": d.metadata.get("section"),
             "source": d.metadata.get("source"), "url": d.metadata.get("url"),
             "license": d.metadata.get("license")} for i, d in enumerate(docs, 1)]


def make_sonnet(settings, max_tokens: int = 1024):
    """Claude Sonnet through LangChain (needs ANTHROPIC_API_KEY)."""
    from langchain_anthropic import ChatAnthropic
    return ChatAnthropic(model=settings.rag_model, max_tokens=max_tokens, max_retries=2)


def build_answer_chain(llm):
    """Inputs: ``question``, ``sources`` (formatted), ``trip`` (str), ``history`` (messages)."""
    prompt = ChatPromptTemplate.from_messages([
        ("system", SYSTEM_PROMPT),
        MessagesPlaceholder("history"),
        ("human", "Sources:\n\n{sources}\n\nTrip details: {trip}\n\nQuestion: {question}"),
    ])
    return prompt | llm | StrOutputParser()


def history_messages(turns: list[tuple[str, str]]) -> list[BaseMessage]:
    out: list[BaseMessage] = []
    for q, a in turns:
        out += [HumanMessage(q), AIMessage(a)]
    return out


def _plain(line: str) -> str:
    s = line.strip()
    if s.startswith("|"):                              # Markdown table row -> "a / b / c;"
        if re.fullmatch(r"\|[\s:\-|]+\|?", s):
            return ""                                  # the |---|---| separator
        return " / ".join(c.strip() for c in s.strip("|").split("|")) + ";"
    return s


def _first_sentences(text: str, limit: int = 420) -> str:
    lines = (_plain(line) for line in text.splitlines()[1:]   # drop the "Title > Section" line
             if line.strip() and not line.lstrip().startswith("#"))
    body = "\n".join(line for line in lines if line)
    body = re.sub(r"\s+", " ", body).strip()
    if len(body) <= limit:
        return body
    cut = body[:limit]
    end = max(cut.rfind(". "), cut.rfind("? "), cut.rfind("! "))
    return (cut[:end + 1] if end > limit // 3 else cut.rstrip() + "...")


def extractive_answer(question: str, docs: list[Document], max_passages: int = 2) -> str:
    if not docs:
        return ("I couldn't find anything about that in the help guide. Please check with the "
                "airline, the hotel or an official government website.")
    # skip near-empty passages ("Highlights are listed below."), keep the source numbering
    useful = [(i, s) for i, s in ((i, _first_sentences(d.page_content)) for i, d in enumerate(docs, 1))
              if len(s) >= 150] or [(1, _first_sentences(docs[0].page_content))]
    lines = ["Here is what I found:"]
    lines += [f"[{i}] {s}" for i, s in useful[:max_passages]]
    return "\n".join(lines)
