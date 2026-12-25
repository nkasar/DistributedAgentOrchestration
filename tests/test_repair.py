"""Phase 10: trouble is noticed, and a person can end it. Everything they do is recorded."""
import asyncio
import os
import re
import time
from pathlib import Path

import pytest

pytest.importorskip("temporalio")

from temporalio import workflow  # noqa: E402
from temporalio.client import WorkflowFailureError, WorkflowUpdateFailedError  # noqa: E402
from temporalio.worker import Worker  # noqa: E402

from tests.test_sagas import BOTH, FLIGHT, NAME, always, until, world  # noqa: E402
from travel_a2a import metrics  # noqa: E402
from travel_a2a.config import Settings  # noqa: E402
from travel_a2a.temporal import Repair, TripWorkflow  # noqa: E402
from travel_a2a.temporal.attention import look  # noqa: E402
from travel_a2a.temporal.reconcile import StaffAction, StaffWorkflow  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent


class Events:
    def __init__(self, works=True):
        self.seen, self.works = [], works

    def emit(self, trip_id, event):
        self.seen.append((trip_id, event))
        return self.works

    def of(self, kind):
        return [e for _, e in self.seen if e["type"] == kind]


def repair(t, *args):
    return t.handle.execute_update(TripWorkflow.repair, Repair(*args))


async def given_up(w, **params):
    """A trip that could not cancel its flight."""
    t = await w.new_trip(**{"rollback_timeout_seconds": 3, **params})
    t.events = t.acts.sink = Events()
    await t.chat(FLIGHT, "cheapest", NAME)
    t.code = t.flight.booked()[0]
    t.flight.fault = always("down")
    await t.handle.execute_update(TripWorkflow.cancel_trip)
    return t


async def found(w, t, needs):
    for _ in range(100):            # the list of trips lags behind a little
        mark = next((x for x in (await look(w.client)).trips if x.id == t.handle.id), None)
        if (mark.needs if mark else None) == needs:
            return mark
        await asyncio.sleep(0.1)
    raise AssertionError(f"not listed as {needs}: {mark}")


# ------------------------------------------------------------------- trips
async def a_person_lets_it_try_again(w):
    t = await given_up(w)
    await until(t, "needs_attention")
    mark = await found(w, t, "person")
    assert t.code in mark.what[0] and mark.seconds >= 0
    assert "A person has to look" in await t.chat("hello?")
    assert "needs_attention" in await repair(t, "retry", "Grace")   # too early: still down
    t.flight.heal()
    await asyncio.sleep(2)
    assert "The trip is canceled" in await repair(t, "retry", "Grace")
    result = await t.result()
    assert result.outcome == "canceled" and result.bookings == {} and t.flight.booked() == []
    await found(w, t, None)
    assert [(e["action"], e["by"]) for e in t.events.of("repair")] == [("retry", "Grace")] * 2
    assert t.code in t.events.of("repair")[0]["about"][0]
    assert "Everything is undone now" in t.events.of("notice")[-1]["text"]     # the traveller hears it


async def a_person_closes_it_by_hand(w):
    t = await given_up(w)
    await until(t, "needs_attention")
    with pytest.raises(WorkflowUpdateFailedError):          # not without saying what was done
        await repair(t, "close", "Grace")
    with pytest.raises(WorkflowUpdateFailedError):
        await repair(t, "close", " ", "canceled by phone")
    assert t.events.of("repair") == []
    assert "The trip is closed" in await repair(t, "close", "Grace", "canceled by phone")
    result = await t.result()
    assert result.outcome == "closed" and "canceled by phone" in result.notes[-1]
    assert result.bookings["flight"]["confirmation"] == t.code
    t.flight.heal()
    assert (await t.reconcile()).attention == []            # nobody is asked about it again
    assert t.flight.booked() == [t.code]                    # and nothing is canceled behind their back


async def no_need_to_wait_for_the_next_try(w):
    """The pauses grow up to ten minutes. Who has repaired the agent can say: now."""
    t = await given_up(w, rollback_timeout_seconds=600)
    await found(w, t, "undoing")
    await asyncio.sleep(9)
    t.flight.heal()
    await asyncio.sleep(0.5)
    began = time.monotonic()
    assert "The trip is canceled" in await repair(t, "retry", "Grace")
    assert time.monotonic() - began < 6
    assert (await t.result()).outcome == "canceled" and t.flight.booked() == []


async def a_rollback_can_be_closed_before_it_gives_up(w):
    t = await given_up(w, rollback_timeout_seconds=600)
    assert "closed" in await repair(t, "close", "Grace", "canceled at the desk")
    assert (await t.result()).outcome == "closed"


async def nothing_is_done_without_a_record(w):
    t = await given_up(w)
    await until(t, "needs_attention")
    t.flight.heal()
    t.acts.sink = Events(works=False)
    reply = asyncio.create_task(repair(t, "retry", "Grace"))
    await asyncio.sleep(3)
    assert not reply.done() and t.flight.booked() == [t.code]
    t.acts.sink = Events()                                  # the log works again
    assert "canceled" in await reply and t.flight.booked() == []


async def a_healthy_trip_refuses_repairs(w):
    t = await w.new_trip()
    await t.chat(FLIGHT, "cheapest", NAME)
    for action in ("retry", "close"):
        with pytest.raises((WorkflowUpdateFailedError, Exception)):
            await repair(t, action, "Grace", "why not")
    assert len(t.flight.booked()) == 1


async def one_outage_does_not_hold_up_the_other_cancellation(w):
    t = await w.new_trip(rollback_timeout_seconds=3)
    t.acts.sink = Events()
    await t.chat(BOTH, "cheapest", NAME, "4 nights")
    t.hotel.fault = lambda text, data: "lost" if "Option" in text else "down" if data or text == "settle" else None
    await t.chat("Option 2")
    await t.handle.execute_update(TripWorkflow.cancel_trip)
    status = await until(t, "needs_attention")
    assert t.flight.booked() == [] and "hotel" in " ".join(status["undoing"])
    t.hotel.heal()
    await asyncio.sleep(2)
    await repair(t, "retry", "Grace")
    await t.result()
    assert t.hotel.booked() == []


# ------------------------------------------------- bookings and stuck trips
@workflow.defn(name="TripWorkflow", sandboxed=False)
class Broken:
    @workflow.run
    async def run(self, _params: dict) -> None:
        raise RuntimeError("a bug in the new version")


def staff(w, t, *args):
    return w.client.execute_workflow(StaffWorkflow.run, StaffAction(*args),
                                     id=f"staff-{time.monotonic_ns()}", task_queue=t.queue)


async def refused(call):
    with pytest.raises(WorkflowFailureError) as e:
        await call
    return str(e.value.cause.cause)


async def leftover_bookings_are_canceled_or_kept(w):
    t = await w.new_trip()
    t.acts.sink = Events()
    await t.chat(FLIGHT, "cheapest", NAME)
    mine = t.flight.booked()[0]
    lost, wanted = (t.flight.agent.bookings.create("FL", {"type": "flight"}, None, "no-such-trip")["confirmation"]
                    for _ in range(2))
    assert len((await t.reconcile()).attention) == 2
    assert "is in order" in await refused(staff(w, t, "cancel", mine, "Grace"))
    assert "no confirmed booking" in await refused(staff(w, t, "cancel", "FLNOPE", "Grace"))
    assert "say why" in await refused(staff(w, t, "keep", wanted, "Grace"))
    assert "needs a database" in await refused(staff(w, t, "keep", wanted, "Grace", "group booking"))
    assert t.acts.sink.of("repair") == []
    assert await staff(w, t, "cancel", lost, "Grace") == f"Canceled flight booking {lost}."
    assert sorted(t.flight.booked()) == sorted([mine, wanted])
    assert t.acts.sink.of("repair")[0]["by"] == "Grace"


async def a_stuck_trip_is_noticed_and_can_be_stopped(w):
    t = await w.new_trip()
    t.acts.sink = Events()
    async with Worker(w.client, task_queue="broken", workflows=[Broken]):
        await w.client.start_workflow("TripWorkflow", {}, id="stuck-1", task_queue="broken")
        code = t.flight.agent.bookings.create("FL", {}, None, "stuck-1")["confirmation"]
        for _ in range(300):
            if (await look(w.client)).stuck == ["stuck-1"]:
                break
            await asyncio.sleep(0.1)
        else:
            raise AssertionError("not noticed")
        # it must not keep the bookings check from looking at the others
        other = t.flight.agent.bookings.create("FL", {}, None, "no-such-trip")["confirmation"]
        report = await t.reconcile()
        assert report.checked == 2 and [other in line for line in report.attention] == [True]
        await t.chat(FLIGHT)
        assert "this trip works" in await refused(staff(w, t, "stop", t.handle.id, "Grace", "why not"))
        assert code in await staff(w, t, "stop", "stuck-1", "Grace", "broken by version 7")
        assert "stopped from outside" in " ".join((await t.reconcile()).attention)
        assert "Canceled" in await staff(w, t, "cancel", code, "Grace")
        assert [e["action"] for e in t.acts.sink.of("repair")] == ["stop", "cancel"]


def test_repairs():
    async def scenario():
        async with world() as w:
            await asyncio.gather(*(s(w) for s in (
                a_person_lets_it_try_again, a_person_closes_it_by_hand, no_need_to_wait_for_the_next_try,
                a_rollback_can_be_closed_before_it_gives_up, nothing_is_done_without_a_record,
                a_healthy_trip_refuses_repairs, one_outage_does_not_hold_up_the_other_cancellation)))
    asyncio.run(asyncio.wait_for(scenario(), 100))


def test_repairs_outside_a_trip():
    async def scenario():
        async with world() as w:
            await asyncio.gather(leftover_bookings_are_canceled_or_kept(w),
                                 a_stuck_trip_is_noticed_and_can_be_stopped(w))
    asyncio.run(asyncio.wait_for(scenario(), 100))


def test_a_kept_booking_is_not_reported_again(database_url):
    from travel_a2a.storage.postgres import PostgresStorage, confirmed_bookings, keep_booking
    code = PostgresStorage(database_url, "flight").bookings.create("FL", {})["confirmation"]
    assert [b[1] for b in confirmed_bookings(database_url, 0, 60)] == [code]
    keep_booking(database_url, "flight", code, "Grace", "group booking")
    keep_booking(database_url, "flight", code, "Grace", "twice is fine")
    assert confirmed_bookings(database_url, 0, 60) == []


# ------------------------------------------------------------------ monitor
def monitor(**kw):
    pytest.importorskip("fastapi")
    from travel_a2a.monitor import Monitor
    return Monitor(None, Settings(database_url=kw.pop("url", "")), **kw)


def value(name, /, **labels):
    return metrics.REGISTRY.get_sample_value(name, labels)


def test_the_monitor_goes_on_when_it_cannot_look_somewhere(tmp_path):
    m = monitor(backups=str(tmp_path))
    (tmp_path / "a.tar.gz").write_text("x")
    (tmp_path / ".half.part").write_text("x")
    asyncio.run(m.look())           # there is no Temporal client
    assert list(m.problems) == ["temporal"]
    assert value("travel_dependency_up", name="temporal") == 0
    assert value("travel_dependency_up", name="backups") == 1
    assert 0 <= value("travel_backup_age_seconds") < 60


def test_the_monitor_records_alerts_and_notices_silence(database_url, monkeypatch):
    from travel_a2a import monitor as module
    m = monitor(url=database_url, alertmanager="http://127.0.0.1:9")
    m.receive({"alerts": [
        {"status": "firing", "labels": {"alertname": "AgentDown"}, "annotations": {"summary": "hotel"}},
        {"status": "firing", "labels": {"alertname": "Watchdog"}}]})
    assert [(e["name"], e["state"]) for e in m._log.history("alerts")] == [("AgentDown", "firing")]
    assert m.hears_alerts
    m.watchdog_at -= module.WATCHDOG_SILENCE + 1
    assert not m.hears_alerts
    assert "can't be reached" in module.render(m, m.firing())


def test_the_page_shows_text_and_never_runs_it():
    from travel_a2a import monitor as module
    from travel_a2a.temporal.attention import Attention, TripInTrouble
    m = monitor()
    m.found = Attention(3, [TripInTrouble("<b>t1", "person", time.time() - 7200, ["<script>x"])], ["t2"], ["y"])
    page = module.render(m, [{"labels": {"alertname": "AgentDown"}, "annotations": {"summary": "<i>"}}])
    assert "<script>" not in page and "<b>t1" not in page and "<i>" not in page
    for text in ("has given up after 2 hours", "docs/RUNBOOK.md#agentdown", "3 trips in progress"):
        assert text in page


def test_calls_and_breakers_are_counted():
    async def scenario():
        async with world() as w:
            t = await w.new_trip()

            def calls(outcome):
                return value("travel_agent_calls_total", agent="flight", outcome=outcome)
            assert value("travel_agent_call_seconds_count", agent="hotel") is not None   # before any call
            before = {o: calls(o) for o in ("ok", "failed", "skipped")}
            await t.chat(FLIGHT)
            assert calls("ok") == before["ok"] + 1
            t.flight.fault = always("down")
            for _ in range(3):
                await t.chat("cheapest")
            assert calls("failed") >= before["failed"] + 3 and calls("skipped") > before["skipped"]
            assert value("travel_breaker_open", agent="flight") == 1
            t.flight.heal()
            for _ in range(80):         # also without a new call: the probe has got through
                if not value("travel_breaker_open", agent="flight"):
                    await t.chat("cheapest")            # closes it for good
                    assert value("travel_breaker_open", agent="flight") == 0
                    return
                await asyncio.sleep(0.1)
            raise AssertionError("the breaker still counts as open")
    asyncio.run(scenario())


def test_metrics_hold_no_trip_and_no_name():
    text = metrics.page()[0].decode()
    assert "travel_agent_calls_total" in text
    assert "trip-" not in text and NAME not in text


# ------------------------------------------------------------- the runbook
def test_every_alert_has_its_place_in_the_runbook():
    rules = (ROOT / "deploy/distributed/monitoring/rules.yml").read_text(encoding="utf-8")
    book = (ROOT / "docs/RUNBOOK.md").read_text(encoding="utf-8")
    alerts = re.findall(r"- alert: (\w+)", rules)
    assert len(alerts) == len(set(alerts)) > 15
    assert sorted(re.findall(r"^### (\w+)$", book, re.M)) == sorted(alerts)


def test_every_command_in_the_runbook_exists():
    import subprocess
    import sys
    book = (ROOT / "docs/RUNBOOK.md").read_text(encoding="utf-8")
    commands = set(re.findall(r"main\.py (temporal-[a-z]+)", book))
    text = subprocess.run([sys.executable, "main.py", "--help"], cwd=ROOT, capture_output=True,
                          encoding="utf-8", env={**os.environ, "PYTHONIOENCODING": "utf-8"}).stdout
    assert commands and all(c in text for c in commands)
    for file in re.findall(r"\]\((\w+\.md)", book):
        assert (ROOT / "docs" / file).exists(), file


def test_every_number_in_a_rule_exists():
    """A misspelled metric would make an alert that never fires."""
    pytest.importorskip("fastapi")
    from travel_a2a import monitor as _  # noqa: F401
    rules = (ROOT / "deploy/distributed/monitoring/rules.yml").read_text(encoding="utf-8")
    known = {s.name for m in metrics.REGISTRY.collect() for s in m.samples} | {m.name for m in metrics.REGISTRY.collect()}
    for name in set(re.findall(r"\btravel_\w+", rules)):
        assert name in known or re.sub("_(bucket|total)$", "", name) in known, name


def test_the_limit_for_slow_is_exact():
    """Prometheus guesses between two buckets, so a limit there would be wrong by seconds."""
    rules = (ROOT / "deploy/distributed/monitoring/rules.yml").read_text(encoding="utf-8")
    [limit] = re.findall(r"travel_agent_call_seconds_bucket\[5m\]\)\)\) > (\d+)", rules)
    assert int(limit) in metrics.SECONDS


def test_a_new_worker_meets_the_agents_before_the_first_trip():
    """Or the first call to a slow agent takes twice as long, fails, and opens the breaker."""
    from types import SimpleNamespace
    from tests.test_sagas import Faulty
    from travel_a2a.a2a import A2AClient, A2AServer, InProcessTransport
    from travel_a2a.agents import build_flight_agent
    from travel_a2a.temporal.worker import Workers
    flight = A2AClient(InProcessTransport(A2AServer(build_flight_agent(Settings()))))
    asked, fetch = [], flight.transport.fetch_card
    flight.transport.fetch_card = lambda: asked.append(1) or fetch()
    dead = Faulty(build_flight_agent(Settings()))
    dead.fault = always("down")                 # one that is down must not stop the worker

    async def scenario():
        stop = asyncio.Event()
        stop.set()
        agents = SimpleNamespace(remotes={"hotel": dead, "flight": flight}, breakers={})
        await Workers([], agents, None).run(stop)
    asyncio.run(scenario())
    assert asked == [1]
    flight.send_message("Fly from Paris to Rome")
    assert asked == [1]


@pytest.mark.parametrize("ends, code", [(None, 0), ("Not done: x", 1), (3, 3)])
def test_the_exit_code_says_whether_the_repair_worked(ends, code):
    import subprocess
    import sys
    program = ("import main, atexit, os\natexit.register(os._exit, 139)\n"     # a crash at the end
               f"async def work():\n    print('done')\n    if {ends!r}: raise SystemExit({ends!r})\n"
               "main._run_and_leave(work())")
    done = subprocess.run([sys.executable, "-c", program], cwd=ROOT, capture_output=True, text=True)
    assert (done.returncode, done.stdout.strip()) == (code, "done")
    assert done.stderr.strip() == (ends if isinstance(ends, str) else "")
