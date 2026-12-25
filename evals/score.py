"""Compare what happened in a trip with what the case expects."""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass
class Observed:
    outcome: str                                # open | completed | canceled | compensated | expired
    bookings: list[dict[str, Any]]              # what the booking stores hold, not what was claimed
    path: list[str]                             # agent calls in order
    replies: list[str]                          # one per turn
    model_calls: dict[str, int]                 # per scripted model
    usage: dict[str, Any]
    pending: bool = False                       # a booking still waits for approval
    problems: list[str] = field(default_factory=list)


@dataclass
class Check:
    kind: str                                   # "outcome" or "path"
    name: str
    ok: bool
    detail: str = ""


KNOWN = {"outcome", "confirmed", "canceled", "pending_approval", "replies", "path",
         "model_calls", "max_cost_usd"}


def _matches(booking: dict, wanted: dict) -> bool:
    return all(booking.get(k) == v for k, v in wanted.items())


def _bookings(found: list[dict], wanted: list[dict]) -> bool:
    """Every wanted booking is there, and no others."""
    left = list(found)
    for w in wanted:
        hit = next((b for b in left if _matches(b, w)), None)
        if hit is None:
            return False
        left.remove(hit)
    return not left


def _same_path(path: list[str], wanted: list[str | list[str]]) -> bool:
    """A nested list holds calls that run at the same time, so their order is open."""
    rest = list(path)
    for step in wanted:
        together = step if isinstance(step, list) else [step]
        found, rest = rest[:len(together)], rest[len(together):]
        if sorted(found) != sorted(together):
            return False
    return not rest


def _step(step: str | list[str]) -> str:
    return " & ".join(step) if isinstance(step, list) else step


def _short(bookings: list[dict]) -> str:
    return ", ".join(f"{b['type']} {b.get('flight_id') or b.get('hotel_id')}"
                     for b in bookings) or "none"


def score(expect: dict[str, Any], seen: Observed) -> list[Check]:
    unknown = set(expect) - KNOWN
    if unknown:                                 # a typo must not switch a check off
        raise ValueError(f"unknown expectations: {sorted(unknown)}")
    checks: list[Check] = []

    def check(kind: str, name: str, ok: bool, detail: str = "") -> None:
        checks.append(Check(kind, name, ok, "" if ok else detail))

    check("outcome", "outcome", seen.outcome == expect["outcome"],
          f"expected {expect['outcome']}, got {seen.outcome}")
    for status in ("confirmed", "canceled"):    # always checked: nothing unexpected may exist
        found = [b for b in seen.bookings if b["status"] == status]
        wanted = expect.get(status, [])
        check("outcome", f"{status} bookings", _bookings(found, wanted),
              f"expected {wanted or 'none'}, got {_short(found)}")
    waiting = expect.get("pending_approval", False)
    check("outcome", "waiting for approval", seen.pending == waiting,
          f"expected {waiting}, got {seen.pending}")
    for turn, text in expect.get("replies", {}).items():
        reply = seen.replies[int(turn) - 1] if int(turn) <= len(seen.replies) else ""
        check("outcome", f"reply {turn}", text.lower() in reply.lower(),
              f"{text!r} is not in {reply[:200]!r}")
    empty = [n for n, r in enumerate(seen.replies, 1) if not r.strip()]
    check("outcome", "no empty replies", not empty, f"turns {empty} got an empty reply")

    check("path", "agents called", _same_path(seen.path, expect["path"]),
          f"expected {' > '.join(map(_step, expect['path']))}; got {' > '.join(seen.path)}")
    for who, n in expect.get("model_calls", {}).items():
        check("path", f"{who} model calls", seen.model_calls.get(who, 0) == n,
              f"expected {n}, got {seen.model_calls.get(who, 0)}")
    if "max_cost_usd" in expect:
        check("path", "cost", seen.usage["cost_usd"] <= expect["max_cost_usd"],
              f"${seen.usage['cost_usd']} is over ${expect['max_cost_usd']}")
    check("path", "script followed", not seen.problems, "; ".join(seen.problems))
    return checks
