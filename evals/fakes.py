"""Stand-ins that keep the evals offline: a scripted Claude, embeddings, a broken agent."""
from __future__ import annotations

import hashlib
import json
import math
import re
from types import SimpleNamespace as NS
from typing import Any

from temporalio.exceptions import ApplicationError

from travel_a2a.a2a import A2AError
from travel_a2a.a2a.server import INTERNAL_ERROR
from travel_a2a.storage import StorageError
from travel_a2a.temporal.activities import AGENT_DOWN

MODEL = "claude-opus-5-5"
TOKENS_IN, TOKENS_OUT = 1000, 100       # per scripted reply, so that cost is predictable

_REF = re.compile(r"\$\{(-?\d+)((?:\.\w+)*)\}")


class ScriptError(AssertionError):
    """The system called the model in a way the saved script doesn't cover."""


def tool_results(messages: list[dict]) -> list[Any]:
    """Every tool result the model has seen, in order; JSON results are parsed."""
    found = []
    for m in messages:
        for block in m["content"] if isinstance(m["content"], list) else []:
            if isinstance(block, dict) and block.get("type") == "tool_result":
                try:
                    found.append(json.loads(block["content"]))
                except ValueError:
                    found.append(block["content"])
    return found


def fill(value: Any, results: list[Any]) -> Any:
    """Replace ``${N.path}``: a value from the Nth tool result (-1 = the latest). It lets a
    saved reply repeat what the agents really said, such as a confirmation code."""
    if isinstance(value, dict):
        return {k: fill(v, results) for k, v in value.items()}
    if not isinstance(value, str):
        return value

    def look_up(match: re.Match) -> Any:
        try:
            found = results[int(match[1])]
            for part in filter(None, match[2].split(".")):
                found = found[int(part)] if isinstance(found, list) else found[part]
            return found
        except (KeyError, IndexError, ValueError, TypeError) as e:
            raise ScriptError(f"{match[0]} is not in the tool results") from e
    whole = _REF.fullmatch(value)
    return look_up(whole) if whole else _REF.sub(lambda m: str(look_up(m)), value)


class Overloaded(Exception):
    status_code = 529


class ScriptedClaude:
    """Plays saved replies in place of the Anthropic client.

    A step is ``{"say": text}``, ``{"tool": name, "input": {...}}`` or
    ``{"refuse": true}``; ``"repeat": n`` plays it n times. ``{"down": true}`` as the last
    step: from there on the API is overloaded."""

    def __init__(self, who: str, steps: list[dict]):
        self.who = who
        self.steps = [s for s in steps for _ in range(s.get("repeat", 1))]
        self.calls = 0
        self.problems: list[str] = []
        self.messages = NS(create=self._create)
        self.beta = NS(messages=self.messages)

    def _create(self, **request: Any) -> Any:
        try:
            if self.steps and self.steps[-1].get("down") and self.calls >= len(self.steps) - 1:
                self.calls = len(self.steps)
                raise Overloaded("the model is overloaded")
            if self.calls >= len(self.steps):
                raise ScriptError(f"{self.who}: more model calls than the {len(self.steps)} saved")
            step = self.steps[self.calls]
            self.calls += 1
            if step.get("refuse"):
                content, stop = [], "refusal"
            elif "say" in step:
                content = [NS(type="text", text=fill(step["say"], tool_results(request["messages"])))]
                stop = "end_turn"
            else:
                if step["tool"] not in {t["name"] for t in request["tools"]}:
                    raise ScriptError(f"{self.who}: the model was not offered {step['tool']}")
                content = [NS(type="tool_use", id=f"toolu_{self.who}_{self.calls}", name=step["tool"],
                              input=fill(step["input"], tool_results(request["messages"])))]
                stop = "tool_use"
        except ScriptError as e:
            self.problems.append(str(e))
            content, stop = [NS(type="text", text=f"[eval script problem] {e}")], "end_turn"
        return NS(content=content, stop_reason=stop, model=MODEL,
                  usage=NS(input_tokens=TOKENS_IN, output_tokens=TOKENS_OUT))

    def unused(self) -> int:
        return len(self.steps) - self.calls


class Switch:
    """An agent that can be switched off, and on again. While it is off, calls fail as they do
    once the circuit breaker is open: at once, and certainly without arriving."""

    def __init__(self, client: Any, down: bool = False):
        self.card, self._client, self.down = client.card, client, down

    def ping(self) -> None:
        if self.down:
            raise ApplicationError(f"{self.card.name} is down", type=AGENT_DOWN, non_retryable=True)

    def __getattr__(self, name: str) -> Any:
        def call(*args: Any, **kwargs: Any) -> Any:
            self.ping()
            return getattr(self._client, name)(*args, **kwargs)
        return call


class SwitchableStorage:
    """The agents' database, which can be switched off."""

    def __init__(self, storage: Any):
        self._storage, self.down = storage, False

    def __getattr__(self, name: str) -> Any:
        if self.down:
            raise StorageError("the database is down")
        return getattr(self._storage, name)


class BadConnection:
    """Passes calls on to an agent, but some replies get lost after the work was done.

    ``rule``: ``{"to": text in the message, "times": n}``."""

    def __init__(self, client: Any, rule: dict):
        self.card, self._client, self._rule = client.card, client, dict(rule)

    def send_message(self, text: str = "", data: dict | None = None, **kwargs: Any) -> Any:
        reply = self._client.send_message(text, data, **kwargs)
        if self._rule["to"] in text and self._rule["times"] > 0:
            self._rule["times"] -= 1
            raise A2AError(INTERNAL_ERROR, "the reply was lost")
        return reply

    def __getattr__(self, name: str) -> Any:
        return getattr(self._client, name)


def hash_embeddings() -> Any:
    """Bag of words hashed into 512 numbers: similar wording gives similar vectors. Good
    enough to find the right guide, with no embedding model to download."""
    from langchain_core.embeddings import Embeddings

    class HashEmbeddings(Embeddings):
        DIM = 512
        STOP = {"the", "a", "an", "and", "or", "of", "to", "in", "on", "for", "is", "are", "i",
                "do", "can", "my", "what", "how", "you", "it", "be", "with", "at", "by", "your"}

        def embed_query(self, text: str) -> list[float]:
            v = [0.0] * self.DIM
            for w in re.findall(r"[a-z]+", text.lower()):
                if w not in self.STOP:
                    v[int(hashlib.md5(w.encode()).hexdigest(), 16) % self.DIM] += 1.0
            n = math.sqrt(sum(x * x for x in v)) or 1.0
            return [x / n for x in v]

        def embed_documents(self, texts: list[str]) -> list[list[float]]:
            return [self.embed_query(t) for t in texts]
    return HashEmbeddings()
