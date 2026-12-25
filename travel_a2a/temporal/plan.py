"""A plan: which agents do what, in which order, and how to undo it. No I/O.

A plan is data, usually a JSON file::

    {"input": {"order": "A-1"},
     "steps": [
       {"name": "stock", "agent": "warehouse", "data": {"action": "reserve", "order": "{input.order}"},
        "undo": {"action": "release", "id": "{result.id}"}},
       {"name": "ship", "agent": "shipping", "text": "Ship {stock.item}"}]}

``{step.field}`` stands for what another agent answered, and makes this step wait for that one.
Steps that don't wait for each other run at the same time. ``{input.field}`` is given when the
plan is started. In ``undo``, ``{result.field}`` is what the step itself brought.
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Any

NAME = re.compile(r"[A-Za-z][\w-]{0,49}")
_REF = re.compile(r"\{([A-Za-z][\w-]*)((?:\.[\w-]+)*)\}")
INPUT, RESULT = "input", "result"
MAX_STEPS = 100


class PlanError(ValueError):
    """The plan can't work as written, or an answer lacks something that it refers to."""


@dataclass
class Step:
    name: str
    agent: str
    text: str = ""
    data: dict | None = None
    needs: list[str] = field(default_factory=list)  # besides the steps that text and data refer to
    undo: dict | None = None        # the message that undoes the step; must be safe to repeat
    repeatable: bool = False        # doing it twice does no harm, for example a question
    optional: bool = False          # if it fails, the others go on
    timeout_seconds: int = 0        # one call to the agent; 0 = as for the whole plan

    def waits_for(self) -> set[str]:
        return (set(self.needs) | refers_to(self.text) | refers_to(self.data)) - {INPUT}


@dataclass
class PlanParams:
    steps: list[Step]
    input: dict = field(default_factory=dict)
    call_timeout_seconds: int = 15
    retry_seconds: int = 60                     # keep trying to reach an agent for this long
    work_timeout_seconds: int = 3600            # for an agent that answers "I'm working on it"
    answer_timeout_seconds: int = 3 * 24 * 3600     # for a person who has to answer or approve
    rollback_timeout_seconds: int = 24 * 3600   # then a person has to look at it


def read_plan(d: Any, given: dict | None = None) -> PlanParams:
    """From JSON. ``given`` goes over the plan's own ``input``."""
    if not isinstance(d, dict) or not isinstance(d.get("steps"), list):
        raise PlanError("a plan is an object with a list of steps")
    try:
        params = PlanParams(**{**d, "steps": [Step(**s) for s in d["steps"]],
                               "input": {**d.get("input", {}), **(given or {})}})
    except TypeError as e:
        raise PlanError(f"the plan has a missing or an unknown field: {e}") from None
    check(params)
    return params


def refers_to(value: Any) -> set[str]:
    if isinstance(value, str):
        return {m[1] for m in _REF.finditer(value)}
    if isinstance(value, dict):
        value = list(value.values())
    return set().union(*map(refers_to, value)) if isinstance(value, list) else set()


def fill(value: Any, known: dict[str, Any]) -> Any:
    """Put the answers in. A text that is only a reference keeps the type of the answer."""
    def look_up(m: re.Match) -> Any:
        found: Any = known.get(m[1])
        for key in filter(None, m[2].split(".")):
            if not isinstance(found, dict) or key not in found:
                raise PlanError(f"there is no {m[0]}")
            found = found[key]
        return found

    if isinstance(value, str):
        whole = _REF.fullmatch(value)
        return look_up(whole) if whole else _REF.sub(lambda m: str(look_up(m)), value)
    if isinstance(value, dict):
        return {k: fill(v, known) for k, v in value.items()}
    return [fill(v, known) for v in value] if isinstance(value, list) else value


def check(plan: PlanParams) -> None:
    """Raises PlanError. Whatever can be found out before the first agent acts is found here."""
    names = [s.name for s in plan.steps]
    if not 1 <= len(names) <= MAX_STEPS:
        raise PlanError(f"a plan has 1 to {MAX_STEPS} steps")
    for s in plan.steps:
        if not isinstance(s.name, str) or not NAME.fullmatch(s.name) or s.name in (INPUT, RESULT):
            raise PlanError(f"{s.name!r} can't be the name of a step")
        if not s.text and not s.data:
            raise PlanError(f"step {s.name} has neither text nor data")
        if unknown := s.waits_for() - set(names):
            raise PlanError(f"step {s.name} refers to {', '.join(sorted(unknown))}, which is no step")
        if unknown := refers_to(s.undo) - {INPUT, RESULT}:
            raise PlanError(f"the undo of {s.name} can only refer to input and result, "
                            f"not to {', '.join(sorted(unknown))}")
    if len(set(names)) < len(names):
        raise PlanError("two steps have the same name")
    for s in plan.steps:
        for value in (s.text, s.data, s.undo):
            _check_input(s.name, value, plan.input)
    done: set[str] = set()
    while len(done) < len(names):
        ready = {s.name for s in plan.steps if s.name not in done and s.waits_for() <= done}
        if not ready:
            raise PlanError(f"these steps wait for each other: {', '.join(sorted(set(names) - done))}")
        done |= ready


def _check_input(step: str, value: Any, given: dict) -> None:
    if isinstance(value, str):
        for m in _REF.finditer(value):
            if m[1] == INPUT:
                try:
                    fill(m[0], {INPUT: given})
                except PlanError as e:
                    raise PlanError(f"step {step}: {e}") from None
    elif isinstance(value, (dict, list)):
        for v in value.values() if isinstance(value, dict) else value:
            _check_input(step, v, given)
