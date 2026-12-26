"""Temporal activities: every call that leaves the workflow.

* A2A calls to the specialists (``send_to_agent``, ``cancel_booking``,
  ``cancel_remote_task``). Each request carries a ``message_id`` that the
  workflow generates deterministically; the A2A server returns the original
  result for a repeated ``messageId`` instead of running the turn twice.
* Every call goes through the agent's circuit breaker and its own thread pool ("lane"), and
  the HTTP request ends before the activity's own time limit does.
* One Claude call for the LLM orchestrator (``llm_turn``). It streams text
  deltas to the event sink so a UI can show the reply as it is written.
"""
from __future__ import annotations

import asyncio
import contextvars
import math
import random
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Callable, TypeVar

from temporalio import activity
from temporalio.exceptions import ApplicationError

from .. import metrics, telemetry, usage
from ..a2a import A2AAuthError, A2AClient, A2AError, TaskState
from ..a2a.client import deadline
from ..a2a.server import INTERNAL_ERROR, TASK_NOT_CANCELABLE, TASK_NOT_FOUND, UNSUPPORTED_OPERATION
from ..agents.orchestrator_prompt import orchestrator_system, orchestrator_tools
from ..agents.specialist import CANCEL_ACTION
from ..agents.trip_logic import RemoteReply
from ..breaker import CircuitBreaker, CircuitOpen
from ..config import Settings
from ..events import EventSink, NullSink, current_trip, new_event, progress_listener

REMOTE_TASK_LOST = "RemoteTaskLost"
UNKNOWN_AGENT = "UnknownAgent"
LLM_REQUEST_INVALID = "LlmRequestInvalid"
NOT_AUTHORIZED = "NotAuthorized"
CANCEL_REFUSED = "CancelRefused"
AGENT_DOWN = "AgentDown"            # the circuit breaker refused the call: nothing was sent
AGENT_SILENT = "AgentSilent"        # the breaker's test call failed: unknown what it did
CLAUDE = "claude"                   # the lane of the orchestrator's model calls
LANES = ("flight", "hotel", "help", CLAUDE)
LANE_SIZE = 16                      # calls at the same time per lane and worker
HEARTBEAT_SECONDS = 3.0     # well below the workflow's HEARTBEAT_TIMEOUT

T = TypeVar("T")


def _hurry() -> None:
    """The HTTP calls of this activity must end before the activity times out."""
    info = activity.info()
    left = [0.9 * info.start_to_close_timeout.total_seconds()] if info.start_to_close_timeout else []
    if info.schedule_to_close_timeout:
        left.append(info.schedule_to_close_timeout.total_seconds() - _age() - 0.5)
    if left:
        deadline.set(time.monotonic() + min(left))


def _age() -> float:
    """Seconds since the workflow asked for this activity, over all attempts."""
    return time.time() - activity.info().scheduled_time.timestamp()


def _pause(least: float | None = None) -> timedelta:
    """The policy's pause before the next attempt, but partly random, so that the trips that
    failed together don't all come back together."""
    info = activity.info()
    policy, seconds = info.retry_policy, 1.0
    if policy:
        seconds = policy.initial_interval.total_seconds() * policy.backoff_coefficient ** min(
            info.attempt - 1, 30)
        if policy.maximum_interval:
            seconds = min(seconds, policy.maximum_interval.total_seconds())
    seconds *= random.uniform(0.5, 1.0)
    return timedelta(seconds=max(seconds, least + random.uniform(0, 1)) if least else seconds)


def _again(e: Exception, least: float | None = None) -> ApplicationError:
    """The error to raise so that Temporal tries again after ``_pause``."""
    kind = e.type if isinstance(e, ApplicationError) else type(e).__name__
    return ApplicationError(str(e), type=kind, next_retry_delay=_pause(least))


async def _in_thread(pool: ThreadPoolExecutor, fn: Callable[..., T], *args: Any) -> T:
    """Run a blocking call in a thread and heartbeat until it returns.

    If this worker dies, the heartbeats stop and Temporal hands the activity to another
    worker within seconds, instead of after the full activity timeout."""
    async def beat() -> None:
        while True:
            activity.heartbeat()
            await asyncio.sleep(HEARTBEAT_SECONDS)

    beating = asyncio.create_task(beat())
    try:
        context = contextvars.copy_context()
        return await asyncio.get_running_loop().run_in_executor(
            pool, lambda: context.run(fn, *args))
    finally:
        beating.cancel()


@dataclass
class SendRequest:
    agent: str
    text: str
    data: dict | None
    task_id: str | None
    context_id: str | None
    message_id: str


@dataclass
class CancelBookingRequest:
    agent: str
    confirmation: str
    context_id: str | None
    message_id: str


@dataclass
class CancelTaskRequest:
    agent: str
    task_id: str


@dataclass
class LostMessage:
    """A message whose reply never came, so nobody knows whether it was processed."""
    agent: str
    message_id: str
    text: str
    data: dict | None
    task_id: str | None
    context_id: str | None


@dataclass
class Settled:
    reply: RemoteReply
    processed: bool         # False: it was not processed, and now never will be


@dataclass
class UndoRequest:
    """One thing to undo: a booking, or whatever a lost message may have done."""
    agent: str
    message_id: str
    confirmation: str | None = None
    context_id: str | None = None
    lost: LostMessage | None = None
    patient: bool = False       # wait for an open circuit breaker instead of giving up


@dataclass
class LlmRequest:
    messages: list[dict]


@dataclass
class LlmResponse:
    content: list[dict]
    stop_reason: str
    usage: dict | None = None       # {tokens, cost_usd}


@dataclass
class Notice:
    text: str
    id: str                     # the same in every attempt, so that a page shows it once


@dataclass
class Audit:
    """Something that a person did to a trip."""
    action: str
    by: str
    note: str
    id: str
    about: list[str]


class TravelActivities:
    def __init__(self, remotes: dict[str, A2AClient], settings: Settings | None = None,
                 llm_client: Any = None, sink: EventSink | None = None):
        self.remotes = remotes
        self.settings = settings or Settings(mode="claude")
        self.sink = sink or NullSink()
        self._llm = llm_client
        self.breakers = {agent: CircuitBreaker(agent, self.settings.breaker_failures,
                                               self.settings.breaker_seconds,
                                               probe=getattr(remote, "ping", None))
                         for agent, remote in remotes.items()}
        for agent in remotes:
            metrics.expect_agent(agent)
        self._pools = {lane: ThreadPoolExecutor(LANE_SIZE, thread_name_prefix=lane)
                       for lane in {*LANES, *remotes}}

    # --------------------------------------------------------------- A2A calls
    def _client(self, agent: str) -> A2AClient:
        client = self.remotes.get(agent)
        if client is None:
            raise ApplicationError(f"unknown agent {agent!r}", type=UNKNOWN_AGENT, non_retryable=True)
        return client

    async def _call_agent(self, agent: str, fn: Callable[..., T], *args: Any,
                          patience: float = 0) -> T:
        """Call an agent through its circuit breaker, in its lane.

        If the breaker is open, the activity fails at once with AGENT_DOWN. Within ``patience``
        seconds after it was scheduled, it waits for the breaker instead. A failed test call ends
        the activity too, unless its patience is endless."""
        self._client(agent)
        breaker = self.breakers[agent]
        try:
            test = breaker.enter()
        except CircuitOpen as e:
            metrics.AGENT_CALLS.labels(agent, "skipped").inc()
            if _age() < patience:
                raise _again(e, e.retry_in) from e
            # AGENT_DOWN promises that nothing was sent, so it is for the first attempt only
            kind = AGENT_DOWN if activity.info().attempt == 1 else AGENT_SILENT
            raise ApplicationError(str(e), type=kind, non_retryable=True) from e
        _hurry()
        began, outcome = time.monotonic(), "failed"
        try:
            result = await _in_thread(self._pools[agent], fn, *args)
            outcome = "ok"
        except asyncio.CancelledError:
            details = activity.cancellation_details()
            if details and details.timed_out:
                breaker.failed(test, activity.info().attempt)
            else:
                breaker.left(test)
            raise
        except ApplicationError as e:       # the agent answered, only not what we wanted
            outcome = "rejected"
            breaker.succeeded(test)
            if e.non_retryable:
                raise
            raise _again(e) from e
        except Exception as e:
            if isinstance(e, A2AError) and e.code != INTERNAL_ERROR:
                outcome = "rejected"
                breaker.succeeded(test)     # an answer too, for example "busy"
            else:
                breaker.failed(test, activity.info().attempt, time.monotonic() - began)
                if test and patience < math.inf:
                    raise ApplicationError(str(e), type=AGENT_SILENT, non_retryable=True) from e
            raise _again(e) from e
        finally:
            metrics.AGENT_CALLS.labels(agent, outcome).inc()
            metrics.AGENT_SECONDS.labels(agent).observe(time.monotonic() - began)
        breaker.succeeded(test)
        return result

    def _send_sync(self, agent: str, text: str, data: dict | None, task_id: str | None,
                   context_id: str | None, message_id: str) -> RemoteReply:
        client = self._client(agent)
        try:
            task = client.send_message(text, data, task_id=task_id, context_id=context_id,
                                       message_id=message_id, trip_id=current_trip.get())
        except A2AAuthError as e:
            raise ApplicationError(str(e), type=NOT_AUTHORIZED, non_retryable=True) from e
        except A2AError as e:
            if e.code in (TASK_NOT_FOUND, UNSUPPORTED_OPERATION):
                # retrying won't help: the remote agent no longer has this task, or the
                # task is already in a terminal state and can't take more messages
                raise ApplicationError(str(e), type=REMOTE_TASK_LOST, non_retryable=True) from e
            raise  # network / server errors: let Temporal retry with backoff
        return RemoteReply.from_task(agent, client.card.name, task)

    def _bind_trip(self) -> None:
        # lets the A2A tracer (EventTracer) tag events with this workflow's id, and an
        # in-process agent (Help Desk) stream its progress to this trip's browsers
        trip_id = activity.info().workflow_id
        current_trip.set(trip_id)
        progress_listener.set(lambda e: self.sink.emit(trip_id, {**e, "transient": True}))

    @staticmethod
    def _span(name: str, **attributes: Any):
        info = activity.info()
        return telemetry.span(name, trip_id=info.workflow_id, attempt=info.attempt, **attributes)

    @activity.defn(name="send_to_agent")
    async def send_to_agent(self, req: SendRequest) -> RemoteReply:
        self._bind_trip()
        activity.logger.info("A2A SendMessage to %s (task %s)", req.agent, req.task_id or "new")
        with self._span("send_to_agent", agent=req.agent) as span:
            # a new request fails at once if the agent is known to be down; one that has
            # already been sent keeps trying, because its outcome is unknown
            reply = await self._call_agent(req.agent, self._send_sync, req.agent, req.text, req.data,
                                           req.task_id, req.context_id, req.message_id,
                                           patience=0 if activity.info().attempt == 1
                                           else self.settings.breaker_seconds)
            span.set(state=reply.state, **(reply.usage or {}))
            return reply

    @activity.defn(name="cancel_booking")
    async def cancel_booking(self, req: CancelBookingRequest) -> RemoteReply:
        """Saga compensation: ask the specialist to cancel a confirmed booking."""
        self._bind_trip()
        with self._span("cancel_booking", agent=req.agent):
            return await self._call_agent(
                req.agent, self._send_sync, req.agent, f"Cancel booking {req.confirmation}",
                {"action": CANCEL_ACTION, "confirmation": req.confirmation},
                None, req.context_id, req.message_id, patience=math.inf)

    # ---------------------------------------------------- lost replies and undo
    def _settle_sync(self, lost: LostMessage) -> Settled:
        client = self._client(lost.agent)
        try:
            task, processed = client.settle_message(lost.message_id, task_id=lost.task_id,
                                                    context_id=lost.context_id)
        except A2AAuthError as e:
            raise ApplicationError(str(e), type=NOT_AUTHORIZED, non_retryable=True) from e
        except A2AError as e:
            if e.code != TASK_NOT_FOUND:
                raise
            # the agent no longer has the task, so the message can't be processed any more
            return Settled(RemoteReply(lost.agent, client.card.name, lost.task_id or "",
                                       lost.context_id or "", TaskState.CANCELED.value,
                                       "The request is no longer there."), False)
        return Settled(RemoteReply.from_task(lost.agent, client.card.name, task), processed)

    @activity.defn(name="settle_message")
    async def settle_message(self, lost: LostMessage) -> Settled:
        """Find out what a message without a reply has done, or block it if nothing."""
        self._bind_trip()
        with self._span("settle_message", agent=lost.agent) as span:
            settled = await self._call_agent(lost.agent, self._settle_sync, lost)
            span.set(processed=settled.processed, state=settled.reply.state)
            return settled

    def _undo_sync(self, req: UndoRequest, attempt: int) -> dict | None:
        code = req.confirmation
        if req.lost:
            reply = self._settle_sync(req.lost).reply
            done = reply.artifacts[-1] if reply.artifacts else {}
            if reply.task_state != TaskState.COMPLETED or not done.get("confirmation"):
                if not reply.task_state.is_terminal:    # don't leave it waiting for an answer
                    self._cancel_task_sync(req.agent, reply.task_id)
                return None
            if done["status"] == "canceled":            # the lost message was a cancellation
                return done
            code = done["confirmation"]
        # a new id per attempt: a repeated id would only repeat an earlier refusal
        r = self._send_sync(req.agent, f"Cancel booking {code}",
                            {"action": CANCEL_ACTION, "confirmation": code}, None,
                            req.context_id, f"{req.message_id}:{attempt}")
        if r.task_state != TaskState.COMPLETED:
            raise ApplicationError(f"booking {code} was not canceled: {r.reply}", type=CANCEL_REFUSED)
        return r.artifacts[-1]

    @activity.defn(name="undo")
    async def undo(self, req: UndoRequest) -> dict | None:
        """Saga compensation. Returns the canceled booking, or None if there was none; until
        one of the two is certain it raises, and Temporal tries again."""
        self._bind_trip()
        with self._span("undo", agent=req.agent):
            return await self._call_agent(req.agent, self._undo_sync, req,
                                          activity.info().attempt,
                                          patience=math.inf if req.patient else 0)

    def _cancel_task_sync(self, agent: str, task_id: str) -> str:
        try:
            return self._client(agent).cancel_task(task_id).state.value
        except A2AError as e:
            if e.code == TASK_NOT_FOUND:
                return "not-found"
            if e.code == TASK_NOT_CANCELABLE:   # already finished: nothing to close
                return e.metadata.get("state", "already-terminal")
            raise

    @activity.defn(name="cancel_remote_task")
    async def cancel_remote_task(self, req: CancelTaskRequest) -> str:
        """Best effort: close a remote task that is still waiting for input."""
        return await self._call_agent(req.agent, self._cancel_task_sync, req.agent, req.task_id)

    # ---------------------------------------------------------------- Claude
    def _llm_sync(self, messages: list[dict], trip_id: str) -> LlmResponse:
        from ..brains.claude_brain import block_to_dict, create_message, make_client, stream_message
        if self._llm is None:
            self._llm = make_client(self.settings.model_timeout)
        mine = {k: c for k, c in self.remotes.items() if k in LANES}     # not the agents of plans
        system = orchestrator_system({k: c.card.to_dict() for k, c in mine.items()})
        tools = orchestrator_tools(list(mine))
        started = time.monotonic()
        try:
            if hasattr(self._llm.messages, "stream"):
                buf: list[str] = []
                last = [time.monotonic()]

                def flush() -> None:
                    if buf:
                        self.sink.emit(trip_id, {"type": "llm_delta", "text": "".join(buf)})
                        buf.clear()
                    last[0] = time.monotonic()

                def on_text(t: str) -> None:  # batch tokens: ~10 events/second at most
                    buf.append(t)
                    if time.monotonic() - last[0] > 0.1:
                        flush()

                self.sink.emit(trip_id, {"type": "llm_start"})
                response = stream_message(self._llm, self.settings, system=system, tools=tools,
                                          messages=messages, on_text=on_text)
                flush()
            else:
                response = create_message(self._llm, self.settings, system=system, tools=tools,
                                          messages=messages)
        except Exception as e:
            status = getattr(e, "status_code", None)
            if status is not None and 400 <= status < 500 and status not in (408, 409, 429):
                raise ApplicationError(f"Claude rejected the request ({status}): {e}",
                                       type=LLM_REQUEST_INVALID, non_retryable=True) from e
            raise  # rate limits, overload, network: Temporal retries
        used = usage.of_response(response)
        self.sink.emit(trip_id, new_event(
            "llm_call", model=getattr(response, "model", None) or self.settings.model,
            stop_reason=str(response.stop_reason), seconds=round(time.monotonic() - started, 2),
            **used))
        return LlmResponse(content=[block_to_dict(b) for b in response.content],
                           stop_reason=str(response.stop_reason), usage=used)

    @activity.defn(name="llm_turn")
    async def llm_turn(self, req: LlmRequest) -> LlmResponse:
        with self._span("Claude call", model=self.settings.model) as span:
            try:
                response = await _in_thread(self._pools[CLAUDE], self._llm_sync, req.messages,
                                            activity.info().workflow_id)
            except CircuitOpen as e:
                if activity.info().attempt > 1 and _age() < self.settings.breaker_seconds:
                    raise _again(e, e.retry_in) from e
                raise ApplicationError(str(e), type=AGENT_DOWN, non_retryable=True) from e
            except ApplicationError:
                raise
            except Exception as e:
                raise _again(e) from e
            span.set(**(response.usage or {}))
            return response

    @activity.defn
    async def wait_for_agent(self, agent: str) -> None:
        """Works once the agent answers again; until then Temporal keeps retrying."""
        client = self._client(agent)
        if self.breakers[agent].state == "open":
            raise ApplicationError(f"{agent} is still not called", type=AGENT_DOWN)
        ping = getattr(client, "ping", None)
        if ping:
            await _in_thread(self._pools[agent], ping)

    @activity.defn
    async def notify(self, notice: Notice) -> None:
        """Show the traveller something they didn't ask for just now."""
        await asyncio.to_thread(self.sink.emit, activity.info().workflow_id,
                                new_event("notice", id=notice.id, text=notice.text))

    @activity.defn
    async def audit(self, a: Audit) -> None:
        """Record what a person did, in the append-only event log. Fails if that is impossible."""
        event = new_event("repair", id=a.id, action=a.action, by=a.by, note=a.note, about=a.about)
        if await asyncio.to_thread(self.sink.emit, activity.info().workflow_id, event) is False:
            raise ApplicationError("the event log is unavailable, so nothing was done", type="NoAudit")

    @property
    def all(self) -> list:
        return [self.wait_for_agent, self.notify, self.audit, self.send_to_agent, self.cancel_booking, self.cancel_remote_task,
                self.settle_message, self.undo, self.llm_turn]
