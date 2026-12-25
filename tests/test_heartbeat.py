"""Slow calls heartbeat, so Temporal notices a dead worker quickly."""
import asyncio
import time

import pytest

pytest.importorskip("temporalio")

from temporalio.testing import ActivityEnvironment  # noqa: E402

from travel_a2a.config import Settings  # noqa: E402
from travel_a2a.temporal import activities as acts  # noqa: E402
from travel_a2a.temporal import workflow as wf  # noqa: E402
from travel_a2a.temporal.worker import build_remotes  # noqa: E402


def test_slow_agent_call_heartbeats(monkeypatch):
    monkeypatch.setattr(acts, "HEARTBEAT_SECONDS", 0.05)
    remotes = build_remotes(Settings())
    send = remotes["flight"].send_message

    def slow(*args, **kwargs):
        time.sleep(0.5)
        return send(*args, **kwargs)
    monkeypatch.setattr(remotes["flight"], "send_message", slow)
    env = ActivityEnvironment()
    beats = []
    env.on_heartbeat = lambda *_: beats.append(1)
    reply = asyncio.run(env.run(acts.TravelActivities(remotes).send_to_agent,
                                acts.SendRequest("flight", "Fly from Paris to Rome", None, None,
                                                 None, "m1")))
    assert "date" in reply.reply and len(beats) >= 3


def test_heartbeats_are_much_more_frequent_than_the_timeout():
    assert acts.HEARTBEAT_SECONDS * 3 < wf.HEARTBEAT_TIMEOUT.total_seconds()
