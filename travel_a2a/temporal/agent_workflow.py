"""AgentWorkflow: run a plan with any A2A agents, and leave nothing half done.

The travel example has a conversation that decides what comes next (``TripWorkflow``). Here a plan
does (see ``plan.py``), and nothing in this file knows what the agents are for.

If a step fails, no new step begins. What the others have done is undone, the latest first. A
step whose outcome is unknown is cleared up before that: the agent is asked, or if it can't say, a
person is. So when the workflow has ended, every step that took effect is either in ``results``, or
undone, or named in ``notes``, or a person has dealt with it.

Outcomes: ``running`` -> ``completed`` | [``undoing`` ->] ``rolled_back`` | ``canceled``, or
``needs_attention``, which waits for ``repair`` like a trip does (``closed``: done by hand).
"""
from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from datetime import datetime, timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError, ApplicationError

with workflow.unsafe.imports_passed_through():
    from ..a2a.models import TaskState
    from ..agents.specialist import DECIDE_ACTION
    from ..agents.trip_logic import RemoteReply
    from .activities import (AGENT_DOWN, NOT_AUTHORIZED, REMOTE_TASK_LOST, UNKNOWN_AGENT, Audit, LostMessage,
                             SendRequest, TravelActivities)
    from .plan import INPUT, RESULT, PlanError, PlanParams, Step, check, fill
    from .plan_activities import (NOT_SENT, REFUSED, PlanActivities, SettleRequest, TaskRequest, UndoMessage)
    from .workflow import (ATTENTION, HEARTBEAT_TIMEOUT, PATIENT_RETRY, QUICK_RETRY, QUICK_TIMEOUT,
                           QUICK_TOTAL, RETRY, UNDO_TIMEOUT, Repair, _cause_type)

NOTHING_DONE = {REMOTE_TASK_LOST, UNKNOWN_AGENT, NOT_AUTHORIZED, AGENT_DOWN, NOT_SENT, REFUSED}
SEND_AGAIN = {AGENT_DOWN, NOT_SENT}
KEEP_SENDING = RetryPolicy(initial_interval=timedelta(seconds=1), maximum_interval=timedelta(seconds=10),
                           non_retryable_error_types=RETRY.non_retryable_error_types)
WAITS = (TaskState.INPUT_REQUIRED, TaskState.AUTH_REQUIRED)


@dataclass
class Answer:
    """From a person, for a step that waits: a text, or a decision about an approval."""
    step: str
    by: str
    text: str = ""
    approved: bool | None = None


@dataclass
class PlanResult:
    outcome: str
    results: dict[str, dict] = field(default_factory=dict)
    undone: list[str] = field(default_factory=list)
    reason: str = ""                # why it did not complete
    notes: list[str] = field(default_factory=list)


@dataclass
class ToDo:
    """Something to clear up. ``what`` moves on from settle or close to undo."""
    step: Step
    what: str                       # settle | close | undo | person
    lost: LostMessage | None = None
    task_id: str = ""

    def __str__(self) -> str:
        at = f"{self.step.name} (agent {self.step.agent})"
        return {"undo": f"undoing {at}",
                "person": f"finding out whether {at} took effect, which its agent can't tell, and undoing it",
                }.get(self.what, f"finding out what became of {at}")


class StepFailed(Exception):
    pass


@workflow.defn
class AgentWorkflow:
    def __init__(self) -> None:
        self.outcome = "running"
        self.steps: dict[str, str] = {}     # name -> pending | running | waiting | completed | failed | skipped
        self.results: dict[str, dict] = {}
        self.undone: list[str] = []
        self.notes: list[str] = []
        self.reason = ""
        self._canceled = False
        self._contexts: dict[str, str | None] = {}
        self._waiting: dict[str, dict] = {}         # step -> {question, approval?}
        self._answers: dict[str, Answer] = {}
        self._order: list[Step] = []                # as they were completed
        self._todo: list[ToDo] = []
        self._since: float | None = None            # when clearing up began to need patience
        self._repair: Repair | None = None

    @workflow.run
    async def run(self, params: PlanParams) -> PlanResult:
        self.params = params
        try:
            check(params)
        except PlanError as e:
            raise ApplicationError(str(e), type="PlanError", non_retryable=True) from None
        self.steps = {s.name: "pending" for s in params.steps}
        await workflow.execute_activity_method(
            PlanActivities.check_agents, [s.agent for s in params.steps],
            start_to_close_timeout=timedelta(seconds=10), retry_policy=RETRY)
        await asyncio.gather(*(self._run_step(s) for s in params.steps))
        await self._clear_up()
        return PlanResult(self.outcome, self.results, self.undone, self.reason, self.notes)

    # ------------------------------------------------------------------ steps
    async def _run_step(self, step: Step) -> None:
        needs = step.waits_for()
        await workflow.wait_condition(lambda: bool(self.reason) or all(
            self.steps[n] in ("completed", "failed", "skipped") for n in needs))
        if self.reason or any(self.steps[n] != "completed" for n in needs):
            self.steps[step.name] = "skipped"
            return
        self.steps[step.name] = "running"
        try:
            known = {**self.results, INPUT: self.params.input}
            await self._work(step, fill(step.text, known), fill(step.data, known))
        except (PlanError, StepFailed) as e:
            self.steps[step.name] = "failed"
            what = f"{step.name} failed: {e}"
            if step.optional:
                self.notes.append(what)
            elif not self.reason:       # the first one; the others stop because of it
                self.reason = what

    async def _work(self, step: Step, text: str, data: dict | None) -> None:
        """One step from its message to its result."""
        reply = await self._send(step, text, data, None)
        looks, until = 0, workflow.now() + timedelta(seconds=self.params.work_timeout_seconds)
        while True:
            state = reply.task_state
            if state == TaskState.COMPLETED:
                self._completed(step, reply)
                return
            if state.is_terminal:
                raise StepFailed(reply.reply or f"the agent answered {state.label}")
            if state in WAITS:
                answer = await self._ask(step, reply)
                if answer is None:
                    why = self.reason and "stopped" or "nobody answered in time"
                    return await self._stop(step, reply, why)
                approval = reply.approval
                if approval:
                    verdict = "approved" if answer.approved else "rejected"
                    self.notes.append(f"{step.name}: {verdict} by {answer.by}.")
                    reply = await self._send(
                        step, f"The request was {verdict}.",
                        {"action": DECIDE_ACTION, "request_id": approval["request_id"],
                         "approved": bool(answer.approved), "by": answer.by}, reply)
                else:
                    self.notes.append(f"{step.name}: answered by {answer.by}.")
                    reply = await self._send(step, answer.text, None, reply)
                until = workflow.now() + timedelta(seconds=self.params.work_timeout_seconds)
                continue
            if self.reason or workflow.now() >= until:
                return await self._stop(step, reply, self.reason and "stopped" or "it took too long")
            looks += 1
            try:        # stop waiting as soon as another step has failed
                await workflow.wait_condition(lambda: bool(self.reason),
                                              timeout=timedelta(seconds=min(2 ** looks, 60)))
            except asyncio.TimeoutError:
                pass
            try:
                reply = await workflow.execute_activity_method(
                    PlanActivities.look_at_task, TaskRequest(step.agent, reply.task_id),
                    schedule_to_close_timeout=max(until - workflow.now(), timedelta(seconds=10)),
                    **self._how(step, QUICK_TIMEOUT, PATIENT_RETRY))
            except ActivityError as e:
                self._todo.append(ToDo(step, "close", task_id=reply.task_id))
                raise StepFailed(f"the agent no longer answers: {e.cause or e}") from None

    def _completed(self, step: Step, reply: RemoteReply) -> None:
        result: dict = {"reply": reply.reply}
        for artifact in reply.artifacts:
            result.update(artifact)
        self.results[step.name] = result
        self._contexts[step.name] = reply.context_id or None
        self._order.append(step)
        self.steps[step.name] = "completed"

    async def _ask(self, step: Step, reply: RemoteReply) -> Answer | None:
        """Wait for a person. None: the time is up, or the plan has stopped."""
        self.steps[step.name] = "waiting"
        self._waiting[step.name] = {"question": reply.reply, "approval": reply.approval}
        self._answers.pop(step.name, None)
        try:
            await workflow.wait_condition(lambda: bool(self.reason) or step.name in self._answers,
                                          timeout=timedelta(seconds=self.params.answer_timeout_seconds))
        except asyncio.TimeoutError:
            pass
        del self._waiting[step.name]
        self.steps[step.name] = "running"
        return None if self.reason else self._answers.pop(step.name, None)

    async def _stop(self, step: Step, reply: RemoteReply, why: str) -> None:
        """Close a task that is not finished. It may just have finished: then it counts."""
        todo = ToDo(step, "close", task_id=reply.task_id)
        if not await self._closed(todo, False, **self._quick()):
            self._todo.append(todo)
        elif step.name in self.results:
            return
        raise StepFailed(why)

    # ---------------------------------------------------------------- messages
    def _how(self, step: Step, timeout: timedelta, retry: RetryPolicy) -> dict:
        return dict(task_queue=f"{workflow.info().task_queue}-{step.agent}", start_to_close_timeout=timeout,
                    heartbeat_timeout=HEARTBEAT_TIMEOUT, retry_policy=retry)

    async def _send(self, step: Step, text: str, data: dict | None, to: RemoteReply | None) -> RemoteReply:
        """Send one message and get the answer. Raises StepFailed; if the message may have had an
        effect all the same, that is on the list of things to clear up."""
        one = timedelta(seconds=step.timeout_seconds or self.params.call_timeout_seconds)
        total = 2 * one + timedelta(seconds=self.params.retry_seconds)
        request = SendRequest(step.agent, text, data, to.task_id if to else None, None, str(workflow.uuid4()))
        how = self._how(step, one, KEEP_SENDING)
        try:
            about = await workflow.execute_activity_method(
                PlanActivities.about_agent, step.agent, schedule_to_close_timeout=total, **how)
        except ActivityError as e:      # nothing was sent
            if to:                      # but the task is still open there
                self._todo.append(ToDo(step, "close", task_id=to.task_id))
            raise StepFailed(f"the agent can't be reached: {e.cause or e}") from None
        try:
            return await self._deliver(request, about.settles or step.repeatable, workflow.now() + total, how)
        except ActivityError as e:
            why = f"no usable answer: {e.cause or e}"
            if about.settles:
                todo = ToDo(step, "settle", LostMessage(
                    step.agent, request.message_id, text, data, request.task_id, None))
                reply = await self._settled(todo, False, **self._quick())
                if reply is None:
                    self._todo.append(todo)
                elif reply.task_state in (TaskState.COMPLETED, *WAITS):
                    return reply    # it did go through, or the task waits for the same answer again
                elif not reply.task_state.is_terminal:
                    self._todo.append(ToDo(step, "close", task_id=reply.task_id))
            elif _cause_type(e) not in NOTHING_DONE:
                if not step.repeatable or step.undo:
                    self._todo.append(ToDo(step, "person"))
            elif to:
                self._todo.append(ToDo(step, "close", task_id=to.task_id))
            raise StepFailed(why) from None

    @staticmethod
    async def _deliver(request: SendRequest, safe: bool, until: datetime, how: dict) -> RemoteReply:
        """If it isn't ``safe`` to repeat the message, try again only if nothing arrived."""
        send = TravelActivities.send_to_agent if safe else PlanActivities.send_once
        if not safe:
            how = {**how, "retry_policy": RetryPolicy(maximum_attempts=1)}
        pause = 1
        while True:
            try:
                return await workflow.execute_activity_method(
                    send, request, schedule_to_close_timeout=max(until - workflow.now(), timedelta(seconds=1)),
                    **how)
            except ActivityError as e:
                if _cause_type(e) not in SEND_AGAIN or workflow.now() >= until:
                    raise
            await asyncio.sleep(pause)
            pause = min(2 * pause, 10)

    # ---------------------------------------------------------------- clear up
    @staticmethod
    def _quick() -> dict:
        return dict(timeout=QUICK_TIMEOUT, retry=QUICK_RETRY, total=QUICK_TOTAL)

    async def _settled(self, todo: ToDo, patient: bool, timeout, retry, total) -> RemoteReply | None:
        try:
            settled = await workflow.execute_activity_method(
                PlanActivities.settle, SettleRequest(todo.lost, patient),
                schedule_to_close_timeout=total, **self._how(todo.step, timeout, retry))
        except ActivityError:
            return None
        return settled.reply

    async def _closed(self, todo: ToDo, patient: bool, timeout, retry, total) -> bool:
        try:
            reply = await workflow.execute_activity_method(
                PlanActivities.close_task, TaskRequest(todo.step.agent, todo.task_id, patient),
                schedule_to_close_timeout=total, **self._how(todo.step, timeout, retry))
        except ActivityError:
            return False
        if reply.task_state == TaskState.COMPLETED:
            self._completed(todo.step, reply)
        return True

    async def _cleared(self, todo: ToDo, patient: bool, **how) -> bool:
        """Do one thing on the list. False: it didn't work (yet)."""
        step = todo.step
        if todo.what == "person":
            return False
        if todo.what == "settle":
            reply = await self._settled(todo, patient, **how)
            if reply is None:
                return False
            if reply.task_state == TaskState.COMPLETED:
                self._completed(step, reply)
            elif not reply.task_state.is_terminal:
                todo.what, todo.task_id = "close", reply.task_id
        if todo.what == "close" and not await self._closed(todo, patient, **how):
            return False
        if step.name not in self.results or not self.reason:
            return True
        todo.what = "undo"
        if step.undo is None:
            self.notes.append(f"{step.name} stands: the plan has no way to undo it.")
            return True
        try:
            data = fill(step.undo, {INPUT: self.params.input, RESULT: self.results[step.name]})
        except PlanError as e:
            workflow.logger.warning("can't undo %s: %s", step.name, e)
            return False
        request = SendRequest(step.agent, f"Undo {step.name}", data, None, self._contexts.get(step.name),
                              str(workflow.uuid4()))
        try:
            await workflow.execute_activity_method(
                PlanActivities.undo_step, UndoMessage(request, patient), schedule_to_close_timeout=how["total"],
                **self._how(step, how["timeout"], how["retry"]))
        except ActivityError as e:
            workflow.logger.warning("could not undo %s: %s", step.name, e.cause or e)
            return False
        del self.results[step.name]
        self.undone.append(step.name)
        return True

    async def _clear_up(self) -> None:
        """First quickly and in order. What doesn't work is then tried for as long as it takes, all
        at the same time, so that one dead agent doesn't hold up the others."""
        final = "canceled" if self._canceled else "rolled_back" if self.reason else "completed"
        if self.reason:
            listed = {t.step.name for t in self._todo}
            self._todo += [ToDo(s, "undo") for s in reversed(self._order) if s.name not in listed]
        if self._todo:
            self.outcome = "undoing"
        for todo in list(self._todo):
            if await self._cleared(todo, False, **self._quick()):
                self._todo.remove(todo)
        if self._todo:
            self._since = workflow.now().timestamp()
        closed = None
        while self._todo:
            self._repair, self.outcome = None, "undoing"
            self._mark("person" if any(t.what == "person" for t in self._todo) else "undoing")
            until = workflow.now() + timedelta(seconds=self.params.rollback_timeout_seconds)
            await asyncio.gather(*(self._clear_or_repair(t, until) for t in list(self._todo)))
            if self._todo and not self._repair:
                self.outcome = "needs_attention"
                self._mark("person")
                await workflow.wait_condition(lambda: self._repair is not None)
            if self._repair and self._repair.action == "close":
                closed, self._todo = self._repair, []
        if closed:
            self.notes.append(f"Closed by hand by {closed.by}: {closed.note}")
        self.outcome = "closed" if closed else final

    async def _clear_or_repair(self, todo: ToDo, until: datetime) -> None:
        clearing = asyncio.create_task(self._cleared(todo, True, timeout=UNDO_TIMEOUT, retry=PATIENT_RETRY,
                                                     total=until - workflow.now()))
        repair = asyncio.create_task(workflow.wait_condition(lambda: self._repair is not None))
        await workflow.wait([clearing, repair], return_when=asyncio.FIRST_COMPLETED)
        if not clearing.done():     # undoing twice is harmless, so the old try may still finish
            clearing.cancel()
            await workflow.wait([clearing])
            return
        repair.cancel()
        if clearing.result():
            self._todo.remove(todo)

    def _mark(self, needs: str) -> None:
        """So that the monitor finds this workflow, as it finds a trip."""
        workflow.upsert_memo({ATTENTION: {"needs": needs, "since": self._since,
                                          "what": [str(t) for t in self._todo]}})

    # ------------------------------------------------------------------ people
    @workflow.query
    def status(self) -> dict:
        return {"outcome": self.outcome, "steps": self.steps, "waiting": self._waiting,
                "results": self.results, "undone": self.undone, "reason": self.reason,
                "todo": [str(t) for t in self._todo], "notes": self.notes}

    @workflow.update
    async def answer(self, answer: Answer) -> str:
        self._answers[answer.step] = answer
        return "Passed on."

    @answer.validator
    def _validate_answer(self, answer: Answer) -> None:
        waiting = self._waiting.get(answer.step)
        if not waiting or answer.step in self._answers:
            raise ValueError(f"step {answer.step} is not waiting for an answer")
        if not answer.by.strip():
            raise ValueError("an answer needs the name of the person who gives it")
        if waiting["approval"] and answer.approved is None:
            raise ValueError("this step needs a decision: approve or reject")
        if not waiting["approval"] and not answer.text.strip():
            raise ValueError("this step needs an answer in words")

    @workflow.update
    async def cancel(self, by: str) -> str:
        """Stop, and undo what was done. Steps that are being sent finish first."""
        if self.reason or self.outcome != "running":
            return f"Too late: {self.reason or self.outcome}"
        self.reason, self._canceled = f"canceled by {by}", True
        return "Canceled. What was done is being undone."

    @workflow.update
    async def repair(self, repair: Repair) -> str:
        """For the staff. Recorded before it has any effect."""
        await workflow.execute_activity_method(
            TravelActivities.audit, Audit(repair.action, repair.by, repair.note, str(workflow.uuid4()),
                                          [str(t) for t in self._todo]),
            start_to_close_timeout=timedelta(seconds=10),
            schedule_to_close_timeout=timedelta(minutes=1), retry_policy=RETRY)
        if not self._todo:
            return f"Nothing to do any more: it is {self.outcome}."
        self._repair = repair
        try:
            await workflow.wait_condition(lambda: (not self._todo or self._repair is not repair)
                                          and self.outcome != "undoing", timeout=timedelta(seconds=20))
        except asyncio.TimeoutError:
            pass
        left = "; ".join(map(str, self._todo))
        return f"Not done yet: {left}" if left else f"It is {self.outcome}."

    @repair.validator
    def _validate_repair(self, repair: Repair) -> None:
        if repair.action not in ("retry", "close"):
            raise ValueError("the action must be retry or close")
        if not repair.by.strip():
            raise ValueError("a repair needs the name of the person who makes it")
        if repair.action == "close" and not repair.note.strip():
            raise ValueError("to close it by hand, say what was done")
        if self._since is None or not self._todo:
            raise ValueError(f"nothing is left to clear up; it is {self.outcome}")
