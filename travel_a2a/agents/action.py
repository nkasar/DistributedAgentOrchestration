"""An A2A agent made of plain functions, for agents that act rather than chat.

    def reserve(data, key):         # key: the same if the message has to be processed again
        ...
        return {"id": "R-1"}        # what the next agents get

    ActionAgent("Warehouse", "Reserves goods", {"reserve": reserve, "release": release}, find=find)

A message names its function: ``{"action": "reserve", "item": "lamp"}``. The function raises
``Refused``, ``Question`` or ``NeedsApproval`` if it can't just do it.
"""
from __future__ import annotations

from typing import TYPE_CHECKING, Any, Callable

from ..a2a import AgentCard, AgentSkill, BaseAgent, Message, Task, TaskState
from ..auth import APPROVE, BOOK, CANCEL, LOCAL
from .specialist import DECIDE_ACTION

if TYPE_CHECKING:
    from ..storage import Turn

Action = Callable[[dict[str, Any], str], dict[str, Any]]


class Refused(Exception):
    """No, for a reason that the caller should see."""


class Question(Exception):
    """A person has to say something first. The function is then called again, with
    ``data["answer"]``."""


class NeedsApproval(Exception):
    """A person has to agree first. The function is then called again, with
    ``data["approved_by"]``, which can't come from anywhere else."""

    def __init__(self, description: str, amount: float = 0):
        super().__init__(description)
        self.amount = amount


class ActionAgent(BaseAgent):
    """``find(key)`` returns the result of the work done under a key, or None. With it, work whose
    report got lost is found again. ``undo(result)`` reverses work whose task is then canceled.
    ``undoing`` names the actions that need the right to cancel; the others need the right to book."""

    def __init__(self, name: str, description: str, actions: dict[str, Action], *,
                 find: Callable[[str], dict | None] = lambda key: None,
                 undo: Callable[[dict], object] | None = None, undoing: tuple[str, ...] = ()):
        self.card = AgentCard(name=name, description=description, skills=[
            AgentSkill(id=a, name=a, description=(f.__doc__ or f"{a}: send data with this action").strip())
            for a, f in actions.items()])
        self.actions, self.find, self.undo, self.undoing = actions, find, undo, undoing

    def process(self, task: Task, message: Message, turn: Turn) -> None:
        if done := self.find(task.id):      # an earlier attempt was cut short
            self._done(task, done)
            return
        caller = turn.caller or LOCAL
        kept = turn.session(f"{task.id}:action")        # {} or the request that waits for a person
        if not kept:
            kept["data"] = {k: v for k, v in message.data.items() if k not in ("answer", "approved_by")}
        elif kept.get("approval"):
            said = message.data
            if said.get("action") != DECIDE_ACTION or said.get("request_id") != task.id:
                return self._ask_for_approval(task, kept["approval"])
            if not caller.may(APPROVE):
                return self.respond(task, "This caller is not allowed to pass on approvals.",
                                    TaskState.INPUT_REQUIRED)
            if said.get("approved") is not True:
                return self.respond(task, "Not approved.", TaskState.FAILED)
            kept["data"]["approved_by"] = str(said.get("by") or caller.name)
        else:
            kept["data"]["answer"] = message.text
        name = str(kept["data"].get("action"))
        if name not in self.actions:
            return self.respond(task, f"I don't know the action {name}, only {', '.join(self.actions)}.",
                                TaskState.FAILED)
        if not caller.may(CANCEL if name in self.undoing else BOOK):
            return self.respond(task, f"This caller is not allowed to {name}.", TaskState.FAILED)
        try:
            result = self.actions[name](dict(kept["data"]), task.id)
        except Refused as e:
            self.respond(task, str(e), TaskState.FAILED)
        except Question as e:
            kept.pop("approval", None)
            self.respond(task, str(e), TaskState.INPUT_REQUIRED)
        except NeedsApproval as e:
            kept["approval"] = {"request_id": task.id, "amount": e.amount, "description": str(e)}
            self._ask_for_approval(task, kept["approval"])
        else:
            self._done(task, result)

    def _ask_for_approval(self, task: Task, approval: dict) -> None:
        self.respond(task, f"A person has to approve this first: {approval['description']}",
                     TaskState.INPUT_REQUIRED, data={"approval_required": approval})

    def _done(self, task: Task, result: dict) -> None:
        self.respond(task, "Done.", TaskState.COMPLETED)
        self.add_artifact(task, "result", result)

    def on_settle(self, task: Task, turn: Turn) -> bool:
        done = None if task.state.is_terminal else self.find(task.id)
        if done:
            self._done(task, done)
        return bool(done)

    def on_cancel(self, task: Task) -> None:
        done = self.find(task.id)
        if done and self.undo:
            self.undo(done)
