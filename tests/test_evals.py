"""The offline eval suite passes, and its scoring notices when something is wrong."""
import asyncio

import pytest

pytest.importorskip("temporalio")

from evals.fakes import ScriptedClaude, ScriptError, fill  # noqa: E402
from evals.runner import load_cases, run_all  # noqa: E402
from evals.score import Observed, score  # noqa: E402

FLIGHT = {"type": "flight", "flight_id": "F1", "status": "confirmed"}
EXPECT = {"outcome": "completed", "confirmed": [{"type": "flight", "flight_id": "F1"}],
          "replies": {"1": "booked"}, "path": ["flight"], "model_calls": {"orchestrator": 2},
          "max_cost_usd": 0.02}


def seen(**changes):
    return Observed(**{**dict(outcome="completed", bookings=[FLIGHT], path=["flight"],
                              replies=["Booked!"], model_calls={"orchestrator": 2},
                              usage={"tokens": 2200, "cost_usd": 0.012}), **changes})


def test_all_cases_pass_offline(monkeypatch):
    # Nothing from the caller's environment may be used: no key, no real database.
    monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
    monkeypatch.setenv("A2A_DATABASE_URL", "postgresql://nobody@127.0.0.1:9/none")
    monkeypatch.setenv("A2A_APPROVAL_OVER_USD", "1")
    results = asyncio.run(run_all(load_cases()))
    failed = {r.case: r.error or [f"{c.name}: {c.detail}" for c in r.checks if not c.ok]
              for r in results if not r.skipped and not r.ok}
    assert not failed
    assert sum(not r.skipped for r in results) >= 10


@pytest.mark.parametrize("wrong, check", [
    ({"outcome": "open"}, "outcome"),
    ({"bookings": []}, "confirmed bookings"),
    ({"bookings": [FLIGHT, {**FLIGHT}]}, "confirmed bookings"),                 # booked twice
    ({"bookings": [FLIGHT, {**FLIGHT, "status": "canceled"}]}, "canceled bookings"),
    ({"pending": True}, "waiting for approval"),
    ({"replies": ["Sorry"]}, "reply 1"),
    ({"replies": ["Booked!", " "]}, "no empty replies"),
    ({"path": ["flight", "flight"]}, "agents called"),
    ({"model_calls": {"orchestrator": 3}}, "orchestrator model calls"),
    ({"usage": {"tokens": 1, "cost_usd": 0.03}}, "cost"),
    ({"problems": ["x"]}, "script followed"),
])
def test_scoring_notices(wrong, check):
    assert all(c.ok for c in score(EXPECT, seen()))
    assert [c.name for c in score(EXPECT, seen(**wrong)) if not c.ok] == [check]


def test_mistakes_in_a_case_are_reported():
    with pytest.raises(ValueError, match="confirmd"):
        score({**EXPECT, "confirmd": []}, seen())
    with pytest.raises(ValueError, match="no such case"):
        load_cases(["nope"])
    with pytest.raises(ScriptError):
        fill("${-1.code}", [{"other": 1}])
    assert fill({"a": "${0.x.1}", "b": "code ${-1.x}"}, [{"x": [1, 2]}, {"x": "Z"}]) == {
        "a": 2, "b": "code Z"}
    model = ScriptedClaude("m", [])
    model.messages.create(messages=[], tools=[])
    assert "more model calls" in model.problems[0]
