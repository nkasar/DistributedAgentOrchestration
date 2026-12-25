"""What a plan does outside its workflow: calls to any A2A agent.

Agents differ in what they can promise. One with our SettleMessage extension processes a message
once, however often it arrives, and can say afterwards what became of it. For any other agent a
message is sent again only if it is certain that it never arrived, or if the plan says that
repeating it does no harm.
"""
from __future__ import annotations

import math
from dataclasses import dataclass

from temporalio import activity
from temporalio.exceptions import ApplicationError

from ..a2a import A2AAuthError, A2AError, TaskState
from ..a2a.client import not_sent
from ..a2a.server import (BUSY, INTERNAL_ERROR, METHOD_NOT_FOUND, TASK_NOT_CANCELABLE, TASK_NOT_FOUND,
                          UNSUPPORTED_OPERATION)
from ..agents.trip_logic import RemoteReply
from .activities import (AGENT_DOWN, NOT_AUTHORIZED, UNKNOWN_AGENT, LostMessage, SendRequest, Settled,
                         TravelActivities)

NOT_SENT = "NotSent"            # it is certain that nothing arrived
REFUSED = "Refused"             # the agent answered with an error, so it did nothing
UNDO_REFUSED = "UndoRefused"


@dataclass
class AboutAgent:
    name: str
    settles: bool               # see above


@dataclass
class TaskRequest:
    agent: str
    task_id: str
    patient: bool = False


@dataclass
class SettleRequest:
    lost: LostMessage
    patient: bool = False


@dataclass
class UndoMessage:
    request: SendRequest
    patient: bool = False


class PlanActivities:
    """Uses the breakers, thread pools and clients of ``TravelActivities``."""

    def __init__(self, acts: TravelActivities):
        self.acts = acts

    @activity.defn
    async def check_agents(self, names: list[str]) -> None:
        """A wrong name must show before the first agent acts, not halfway through."""
        unknown = sorted(set(names) - set(self.acts.remotes))
        if unknown:
            raise ApplicationError(
                f"unknown agents: {', '.join(unknown)} (known: {', '.join(sorted(self.acts.remotes))})",
                type=UNKNOWN_AGENT, non_retryable=True)

    @activity.defn
    async def about_agent(self, agent: str) -> AboutAgent:
        client = self.acts._client(agent)
        card = getattr(client, "_card", None)
        if card is None:        # only a real call may tell the breaker that the agent works
            card = await self.acts._call_agent(agent, lambda: client.card, patience=math.inf)
        return AboutAgent(card.name, card.settles)

    def _once_sync(self, req: SendRequest) -> RemoteReply:
        client = self.acts._client(req.agent)
        try:
            _ = client.card     # this worker may not have it yet
        except A2AError as e:
            raise ApplicationError(str(e), type=NOT_SENT) from e
        try:
            return self.acts._send_sync(req.agent, req.text, req.data, req.task_id, req.context_id,
                                        req.message_id)
        except A2AError as e:
            if e.code == BUSY or not_sent(e):
                raise ApplicationError(str(e), type=NOT_SENT) from e
            if e.code != INTERNAL_ERROR:
                raise ApplicationError(str(e), type=REFUSED) from e
            raise

    @activity.defn
    async def send_once(self, req: SendRequest) -> RemoteReply:
        """One try. Fails with NOT_SENT or AGENT_DOWN if the workflow may try again."""
        self.acts._bind_trip()
        with self.acts._span("send_once", agent=req.agent):
            return await self.acts._call_agent(req.agent, self._once_sync, req)

    @activity.defn
    async def look_at_task(self, req: TaskRequest) -> RemoteReply:
        return await self.acts._call_agent(req.agent, self._look_sync, req, patience=math.inf)

    def _look_sync(self, req: TaskRequest) -> RemoteReply:
        client = self.acts._client(req.agent)
        try:
            return RemoteReply.from_task(req.agent, client.card.name, client.get_task(req.task_id))
        except A2AAuthError as e:
            raise ApplicationError(str(e), type=NOT_AUTHORIZED, non_retryable=True) from e

    def _close_sync(self, req: TaskRequest) -> RemoteReply:
        client = self.acts._client(req.agent)
        try:
            return RemoteReply.from_task(req.agent, client.card.name, client.cancel_task(req.task_id))
        except A2AAuthError as e:
            raise ApplicationError(str(e), type=NOT_AUTHORIZED, non_retryable=True) from e
        except A2AError as e:
            if e.code == TASK_NOT_FOUND:
                # Whether it did something before it was forgotten, nobody can say.
                raise ApplicationError(f"the agent no longer has task {req.task_id}") from e
            if e.code not in (TASK_NOT_CANCELABLE, UNSUPPORTED_OPERATION, METHOD_NOT_FOUND):
                raise
        reply = self._look_sync(req)        # it has ended already, or it can't be canceled
        if not reply.task_state.is_terminal:
            raise ApplicationError(f"task {req.task_id} still runs and can't be canceled")
        return reply

    @activity.defn
    async def close_task(self, req: TaskRequest) -> RemoteReply:
        """Cancel a task that has not ended. Returns how it ended, which may be "completed"."""
        self.acts._bind_trip()
        with self.acts._span("close_task", agent=req.agent):
            return await self.acts._call_agent(req.agent, self._close_sync, req,
                                               patience=math.inf if req.patient else 0)

    @activity.defn
    async def settle(self, req: SettleRequest) -> Settled:
        self.acts._bind_trip()
        with self.acts._span("settle", agent=req.lost.agent):
            return await self.acts._call_agent(req.lost.agent, self.acts._settle_sync, req.lost,
                                               patience=math.inf if req.patient else 0)

    def _undo_sync(self, r: SendRequest, attempt: int) -> str:
        # a new id per attempt: a repeated id would only repeat an earlier refusal
        reply = self.acts._send_sync(r.agent, r.text, r.data, None, r.context_id,
                                     f"{r.message_id}:{attempt}")
        if reply.task_state != TaskState.COMPLETED:
            raise ApplicationError(f"{reply.agent_name} did not undo it: {reply.reply}", type=UNDO_REFUSED)
        return reply.reply

    @activity.defn
    async def undo_step(self, req: UndoMessage) -> str:
        """Returns the agent's answer. Raises until the agent says that it is undone."""
        self.acts._bind_trip()
        with self.acts._span("undo_step", agent=req.request.agent):
            return await self.acts._call_agent(req.request.agent, self._undo_sync, req.request,
                                               activity.info().attempt,
                                               patience=math.inf if req.patient else 0)

    @property
    def all(self) -> list:
        return [self.check_agents, self.about_agent, self.send_once, self.look_at_task, self.close_task,
                self.settle, self.undo_step]
