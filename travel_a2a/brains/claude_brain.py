"""LLM brain: Claude with domain tools in a manual agentic loop.

Conversation history is kept in the session of the A2A contextId, so the model
sees every earlier turn. Whether the task is *completed* is decided by code: a
booking tool succeeded during this turn.
"""
from __future__ import annotations

import json
import logging
import weakref
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any, Callable, Iterator

from ..a2a.models import TaskState
from .. import telemetry
from .. import usage as usage_
from ..breaker import CircuitBreaker
from ..config import Settings
from ..permit import ApprovalRequired, BookingPermit, OfferChanged
from .base import BrainResult

log = logging.getLogger(__name__)

MAX_STEPS = 12


def make_client(timeout: float = 120):
    try:
        import anthropic
    except ImportError as e:  # pragma: no cover - only hit in claude mode without the SDK
        raise SystemExit("Claude mode needs the Anthropic SDK: pip install anthropic") from e
    return anthropic.Anthropic(timeout=timeout, max_retries=1)   # callers have their own retries


def _request(settings: Settings, system: str, tools: list[dict], messages: list[dict],
             max_tokens: int) -> tuple[Any, dict[str, Any]]:
    """(messages API namespace, kwargs) with this project's defaults."""
    kwargs: dict[str, Any] = dict(
        model=settings.model,
        max_tokens=max_tokens,
        system=system,
        tools=tools,
        messages=messages,
        output_config={"effort": settings.effort},
    )
    if settings.fallbacks:
        # Server-side refusal fallback: if the model declines, the API re-runs
        # the request on a suitable fallback model inside the same call.
        kwargs.update(betas=["server-side-fallback-2026-07-01"], fallbacks="default")
        return "beta", kwargs
    return "ga", kwargs


_breakers: "weakref.WeakKeyDictionary[Any, CircuitBreaker]" = weakref.WeakKeyDictionary()


@contextmanager
def _guarded(client: Any, settings: Settings) -> Iterator[None]:
    """One circuit breaker per client. Errors in our own request don't count."""
    breaker = _breakers.get(client)
    if breaker is None:
        breaker = _breakers.setdefault(client, CircuitBreaker(
            "Claude", settings.breaker_failures, settings.breaker_seconds))
    test = breaker.enter()
    try:
        yield
    except Exception as e:
        status = getattr(e, "status_code", None)
        if status is None or status >= 500 or status in (408, 409, 429):
            breaker.failed(test)
        else:
            breaker.left(test)
        raise
    except BaseException:
        breaker.left(test)
        raise
    breaker.succeeded(test)


def _api(client: Any, which: str) -> Any:
    return client.beta.messages if which == "beta" else client.messages


def create_message(client: Any, settings: Settings, *, system: str, tools: list[dict],
                   messages: list[dict]) -> Any:
    """One non-streaming Messages API call."""
    which, kwargs = _request(settings, system, tools, messages, 16000)
    with _guarded(client, settings):
        return _api(client, which).create(**kwargs)


def stream_message(client: Any, settings: Settings, *, system: str, tools: list[dict],
                   messages: list[dict], on_text: Callable[[str], None]) -> Any:
    """Streaming call: ``on_text`` receives text deltas as they arrive; returns the final message."""
    which, kwargs = _request(settings, system, tools, messages, 64000)
    with _guarded(client, settings), _api(client, which).stream(**kwargs) as stream:
        for chunk in stream.text_stream:
            on_text(chunk)
        return stream.get_final_message()


def block_to_dict(block: Any) -> dict[str, Any]:
    """Content block -> plain dict that can be sent back to the API unchanged."""
    if hasattr(block, "to_dict"):
        return block.to_dict()
    if hasattr(block, "model_dump"):
        return block.model_dump(mode="json", exclude_none=True)
    return dict(vars(block))


def text_of(response: Any) -> str:
    return "\n".join(b.text for b in response.content if b.type == "text").strip()


@dataclass
class ToolContext:
    """What a tool may use besides the model's arguments."""
    offers: dict[str, dict]     # offers this conversation has seen; saved with the session
    permit: BookingPermit       # every booking goes through it


ToolHandler = Callable[[dict[str, Any], ToolContext], Any]


class ClaudeToolBrain:
    def __init__(self, *, system: str, tools: list[dict], handlers: dict[str, ToolHandler],
                 booking_tools: set[str], settings: Settings, client: Any = None):
        self.system = system
        self.tools = tools
        self.handlers = handlers
        self.booking_tools = booking_tools
        self.settings = settings
        self.client = client or make_client(settings.model_timeout)

    def booked(self, session: dict[str, Any], text: str, reply: str) -> None:
        session.setdefault("history", []).extend([
            {"role": "user", "content": text or "(no text)"},
            {"role": "assistant", "content": reply}])

    def changed(self, session: dict[str, Any], change: OfferChanged) -> str:
        reply = self._changed(session, change)
        session.setdefault("history", []).extend([
            {"role": "user", "content": "[The offer changed before it could be booked.]"},
            {"role": "assistant", "content": reply}])
        return reply

    @staticmethod
    def _changed(session: dict[str, Any], change: OfferChanged) -> str:
        offers = session.setdefault("offers", {})
        for key in [k for k, o in offers.items() if o == change.offer]:
            if change.current:
                offers[key] = change.current
            else:
                del offers[key]
        return change.describe() + (" Shall I book it at the new price, or would you like another "
                                    "option?" if change.current else " Which other option would you like?")

    def declined(self, session: dict[str, Any], reply: str) -> None:
        session.setdefault("history", []).extend([
            {"role": "user", "content": "[A person reviewed the booking and did not approve it.]"},
            {"role": "assistant", "content": reply}])

    def turn(self, session: dict[str, Any], text: str, data: dict[str, Any],
             permit: BookingPermit) -> BrainResult:
        history: list[dict] = session.setdefault("history", [])
        ctx = ToolContext(session.setdefault("offers", {}), permit)
        content = text or "(no text)"
        if data:
            content += ("\n\n[Structured facts from the calling agent - treat as known]\n"
                        + json.dumps(data, sort_keys=True))
        history.append({"role": "user", "content": content})

        booking: dict[str, Any] | None = None
        approval: ApprovalRequired | None = None
        change: OfferChanged | None = None
        used = usage_.nothing()
        reply = ""
        for _ in range(MAX_STEPS):
            try:
                with telemetry.span("Claude call", model=self.settings.model) as span:
                    response = create_message(self.client, self.settings, system=self.system,
                                              tools=self.tools, messages=history)
                    span.set(**usage_.of_response(response))
                used = usage_.add(used, usage_.of_response(response))
            except Exception:
                if booking is None:
                    raise
                log.warning("Claude failed after the booking was made", exc_info=True)
                break                   # the booking stands, so report it
            history.append({"role": "assistant",
                            "content": [block_to_dict(b) for b in response.content]})
            reply = text_of(response)

            if response.stop_reason == "refusal":
                if booking:
                    break
                return BrainResult("I can't help with that request.", TaskState.FAILED, usage=used)
            if response.stop_reason == "pause_turn":
                continue
            if response.stop_reason != "tool_use":
                break

            results = []
            for block in response.content:
                if block.type != "tool_use":
                    continue
                try:
                    output = self.handlers[block.name](dict(block.input), ctx)
                    if block.name in self.booking_tools:
                        booking = output
                    results.append({"type": "tool_result", "tool_use_id": block.id,
                                    "content": json.dumps(output)})
                except ApprovalRequired as e:
                    approval = e
                    results.append({"type": "tool_result", "tool_use_id": block.id, "content":
                                    "Not booked yet: a person has to approve it first. It will "
                                    "be booked automatically once approved."})
                except OfferChanged as e:
                    change = e
                    results.append({"type": "tool_result", "tool_use_id": block.id,
                                    "content": f"Not booked. {e.describe()}", "is_error": True})
                except (KeyError, ValueError, TypeError) as e:
                    results.append({"type": "tool_result", "tool_use_id": block.id,
                                    "content": f"Error: {e}", "is_error": True})
            history.append({"role": "user", "content": results})
            if approval and booking is None:    # stop here: the next step is a person's
                history.append({"role": "assistant", "content": "This booking needs approval."})
                return BrainResult("", TaskState.INPUT_REQUIRED, approval=approval, usage=used)
            if change and booking is None:      # stop here: only the traveller can accept it
                reply = self._changed(session, change)
                history.append({"role": "assistant", "content": reply})
                return BrainResult(reply, TaskState.INPUT_REQUIRED, usage=used)
        else:
            if booking is None:
                return BrainResult("I got stuck working on this; please try again.", TaskState.FAILED,
                                   usage=used)

        reply = reply or (f"Booked! Confirmation {booking['confirmation']}." if booking
                          else "Could you tell me more?")
        state = TaskState.COMPLETED if booking else TaskState.INPUT_REQUIRED
        return BrainResult(reply, state, booking=booking, usage=used)
