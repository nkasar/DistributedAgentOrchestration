"""Break the running system, and see that the right alert comes, that the commands in
docs/RUNBOOK.md repair it, and that the alert ends.

The rules are the real ones, only they wait seconds instead of minutes; tests/failover/rules_test.yml
checks the real times. The hotel agents are behind a proxy that can delay and lose their answers.
"""
import json
import os
import re
import shlex
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

if os.environ.get("A2A_FAILOVER_TESTS") != "1":
    pytest.skip("set A2A_FAILOVER_TESTS=1 to run the failover tests", allow_module_level=True)

from tests.failover.system import FINISH, NAME, ROOT, START, System, run, wait_for  # noqa: E402

HERE = Path(__file__).parent
MONITORING = ROOT / "deploy/distributed/monitoring"


def quicker(folder: Path) -> None:
    for file in MONITORING.iterdir():
        text = file.read_text(encoding="utf-8")
        for slow, fast in ((r"for: \d+m", "for: 5s"), (r"\[5m\]", "[1m]"), ("> 900\\n", "> 15\n"),
                           ("_interval: 10s", "_interval: 3s"), ("scrape_timeout: 5s", "scrape_timeout: 3s"),
                           ("refresh_interval: 5s", "refresh_interval: 2s"),
                           ("group_wait: 5s", "group_wait: 1s"), ("group_interval: 30s", "group_interval: 5s")):
            text = re.sub(slow, fast, text)
        (folder / file.name).write_text(text, encoding="utf-8")


@pytest.fixture(scope="module")
def running(tmp_path_factory):
    folder = tmp_path_factory.mktemp("monitoring")
    quicker(folder)
    os.environ.update(A2A_TEST_MONITORING=folder.as_posix(), A2A_TEST_PROXY=(HERE / "proxy.json").as_posix())
    system = System(str(HERE / "alerts.yml"))
    try:
        system.compose("up", "-d", "--build", "--wait", timeout=900)
        yield system
    finally:
        system.compose("down", "-v", "--timeout", "1")


@pytest.fixture
def system(running):
    running.up()
    network(running)
    # one that is left from the test before must not count for the next one
    try:
        wait_for("quiet", lambda: not firing(running), 75)
    except AssertionError:
        raise AssertionError(f"still firing: {firing(running)}") from None
    return running


def get(system, service, port, path):
    with urllib.request.urlopen(f"http://{system._address(service, port)}{path}", timeout=5) as r:
        return r.read().decode()


def firing(system) -> set[str]:
    try:
        alerts = json.loads(get(system, "prometheus", 9090, "/api/v1/alerts"))["data"]["alerts"]
    except OSError:
        return {"Prometheus does not answer"}
    return {a["labels"]["alertname"] for a in alerts if a["state"] == "firing"} - {"Watchdog"}


def fires(system, *names, within=60):
    began = time.monotonic()
    wait_for(f"{names}", lambda: set(names) <= firing(system), within)
    print(f"\n{', '.join(names)} after {time.monotonic() - began:.0f} s")


def shown(system, name):
    """The alert has come all the way to the page that people look at."""
    wait_for(f"{name} on the page", lambda: f"#{name.lower()}" in get(system, "monitor", 8090, "/"), 30)


def ends(system, *names, within=120):
    wait_for(f"the end of {names}", lambda: not set(names) & firing(system), within)


def network(system, **toxic):
    """How the way to the hotel agents behaves from now on. Nothing: normally."""
    base = f"http://{system._address('proxy', 8474)}"

    def ask(method, path, body=None):
        req = urllib.request.Request(base + path, method=method, data=json.dumps(body or {}).encode())
        with urllib.request.urlopen(req, timeout=5) as r:
            return r.read()
    ask("POST", "/reset")
    if toxic:
        ask("POST", "/proxies/hotel/toxics", toxic)


SLOW = dict(type="latency", stream="downstream", attributes={"latency": 5200})
LOST = dict(type="timeout", stream="downstream", attributes={"timeout": 500})   # it did the work, though
CUT = dict(type="timeout", stream="upstream", attributes={"timeout": 0})        # and nobody is told


def section(alert: str) -> str:
    text = (ROOT / "docs/RUNBOOK.md").read_text(encoding="utf-8")
    return re.split(r"\n#{2,3} ", text.split(f"\n### {alert}\n")[1])[0]


def follow(system, alert: str, command: str, **values) -> str:
    """Do what the runbook says for this alert. ``command`` picks the line, and it must be there."""
    [line] = [x.strip() for x in section(alert).splitlines() if command in x and re.match(
        r"\s*(docker compose|python roll)", x)]
    for word, value in {"YOU": "Grace", **values}.items():
        line = re.sub(rf"\b{word}\b", value, line)
    words = shlex.split(line)
    if words[0] == "python":
        system.roller.roll([w for w in words[2:] if w != "--upgrade"], "--upgrade" in words)
        return ""
    return system.compose(*[p for w in words[2:] for p in ([w, "-T"] if w == "exec" else [w])], timeout=240)


def attention(system) -> str:
    return follow(system, "RollbackNeedsPerson", "temporal-attention")


def outcome(trip, wanted, within=60):
    wait_for(wanted, lambda: trip.status()["outcome"] == wanted, within)


# --------------------------------------------------------- trips and agents
def test_a_cut_network_leaves_a_rollback_for_a_person(system):
    """Nothing gets through to the hotel agents while a trip is canceled."""
    by_retry, by_hand = system.new_trip(), system.new_trip()
    system.clear_bookings()
    for t in (by_retry, by_hand):
        assert t.say_all([*START, NAME, FINISH[0]])["status"]["bookings"].get("flight")
    network(system, **LOST)             # both hotels are booked, but nobody hears of it
    with ThreadPoolExecutor() as pool:
        list(pool.map(lambda t: t.say(FINISH[1]), (by_retry, by_hand)))
    network(system, **CUT)
    for t in (by_retry, by_hand):
        t.say("cancel everything")
    fires(system, "RollbackSlow", "AgentDown", "AgentFailing")
    fires(system, "RollbackNeedsPerson", within=90)
    for t in (by_retry, by_hand):       # until then, a trip would still repair itself
        outcome(t, "needs_attention")
    shown(system, "RollbackNeedsPerson")
    listed = attention(system)
    assert "HAS GIVEN UP" in listed and by_retry.id in listed and by_hand.id in listed
    assert ("hotel", "confirmed") in [(a, s) for a, _, s in system.bookings()]     # it costs money

    network(system)
    ends(system, "AgentDown", within=60)
    assert "The trip is compensated" in follow(system, "RollbackNeedsPerson", "--retry", ID=by_retry.id)
    assert "The trip is closed" in follow(system, "RollbackNeedsPerson", "--close", ID=by_hand.id)
    outcome(by_retry, "compensated")
    assert "ended as compensated" in follow(system, "RollbackNeedsPerson", "--retry", ID=by_retry.id)
    outcome(by_hand, "closed")
    hotels = sorted(s for a, _, s in system.bookings() if a == "hotel")
    assert hotels == ["canceled", "confirmed"]          # closing by hand touches nothing
    ends(system, "RollbackNeedsPerson", "RollbackSlow", "AgentFailing")
    assert "Nothing needs a person" in attention(system)
    log = system.compose("exec", "-T", "worker", "python", "main.py", "temporal-events", "--trip", by_hand.id)
    assert "action: close, by: Grace" in log and "canceled by phone" in log
    assert "RollbackNeedsPerson" in system.compose(
        "exec", "-T", "monitor", "python", "main.py", "temporal-events", "--trip", "alerts")


def test_lost_replies_are_noticed_and_nothing_is_booked_twice(system):
    trip = system.new_trip()
    system.clear_bookings()
    trip.say_all([*START, NAME, FINISH[0]])
    network(system, **LOST)
    said = trip.say(FINISH[1])["reply"]     # the hotel is booked; the answer never arrives
    assert "wait" in said, said
    print(trip.say("1")["reply"])
    fires(system, "AgentFailing")
    shown(system, "AgentDown")          # one cause, one alert: it hides AgentFailing
    assert "#agentfailing" not in get(system, "monitor", 8090, "/")
    network(system)
    follow(system, "AgentFailing", "roll.py")
    ends(system, "AgentDown", "AgentFailing")

    outcome(trip, "completed")          # by itself: it finds out what the lost message did
    booked = system.bookings()
    assert sorted((a, s) for a, _, s in booked) == [("flight", "confirmed"), ("hotel", "confirmed")]


def test_a_slow_agent_is_noticed(system):
    trips = [system.new_trip() for _ in range(4)]
    with ThreadPoolExecutor(4) as pool:
        list(pool.map(lambda t: t.say_all([*START, NAME]), trips))
        network(system, **SLOW)
        answers = pool.map(lambda t: t.say(FINISH[0])["reply"], trips)
        fires(system, "AgentSlow", within=90)
        answers = list(answers)
        odd = [a for a in answers if "Which one would you like" not in a]
        if odd:
            print(odd, system.compose("logs", "--no-log-prefix", "-t", "--since", "2m", "worker", "hotel", "proxy"))
            print(get(system, "prometheus", 9090, "/api/v1/query?query=travel_agent_call_seconds_bucket"
                      "%7Bagent%3D%22hotel%22%7D"))
        assert not odd      # slow, but not lost
    shown(system, "AgentSlow")
    assert "AgentDown" not in firing(system)
    network(system)
    ends(system, "AgentSlow")


def test_a_stuck_trip_and_leftover_bookings(system):
    system.clear_bookings()
    system.compose("exec", "-T", "web", "temporal", "workflow", "start", "--type", "TripWorkflow",
                   "--task-queue", "travel-a2a", "--workflow-id", "stuck", "--input", '"nonsense"')
    with system.database() as db:
        for code, trip in (("HTSTUCK1", "stuck"), ("HTLOST01", "gone"), ("HTKEEP01", "gone")):
            db.execute("INSERT INTO hotel.bookings (confirmation, agent, status, details, trip_id, created_at)"
                       " VALUES (%s, 'hotel', 'confirmed', '{\"type\": \"hotel\"}', %s, now() - interval '1 hour')",
                       (code, trip))
    follow(system, "BookingsCheckMissing", "temporal-reconcile")
    fires(system, "TripStuck", "BookingLeftOver", within=120)
    shown(system, "TripStuck")
    assert "IS STUCK" in attention(system)
    assert "HTSTUCK1" in follow(system, "TripStuck", "--stop", ID="stuck")
    follow(system, "TripStuck", "--cancel", CODE="HTSTUCK1")
    follow(system, "BookingLeftOver", "--cancel", CODE="HTLOST01")
    assert "0 left" in follow(system, "BookingLeftOver", "--keep", CODE="HTKEEP01")
    assert {c: s for _, c, s in system.bookings()} == {
        "HTSTUCK1": "canceled", "HTLOST01": "canceled", "HTKEEP01": "confirmed"}
    ends(system, "TripStuck", "BookingLeftOver")


# --------------------------------------------------------------- machinery
def test_everything_of_a_kind_is_gone(system):
    system.kill(*(c for s in ("worker", "web", "hotel") for c in system.containers(s)))
    fires(system, "NoWorker", "NoWebServer", "AgentDown")
    follow(system, "NoWorker", "up -d")
    ends(system, "NoWorker", "NoWebServer", "AgentDown")


@pytest.mark.parametrize("service, alert", [("temporal", "TemporalDown"), ("postgres", "DatabaseDown")])
def test_the_foundation_is_gone(system, service, alert):
    trip = system.new_trip()
    system.kill(*system.containers(service))
    fires(system, alert, within=90)

    def complain():
        try:
            trip.say("hello")
        except OSError:
            pass
        return "TravellersGetErrors" in firing(system)
    wait_for("the errors to be noticed", complain, 60)
    shown(system, alert)
    assert "#travellersgeterrors" not in get(system, "monitor", 8090, "/")      # one cause, one alert
    follow(system, alert, "up -d")
    ends(system, alert, "TravellersGetErrors")


def test_a_lost_copy_an_old_backup_and_a_dead_monitor(system):
    def old_backups():      # again and again: the backup job looks every 5 minutes and may make a new one
        system.compose("exec", "-T", "backup", "sh", "-c", "touch -d '2 days ago' /backups/*.tar.gz")
        return "BackupTooOld" in firing(system)
    wait_for("BackupTooOld", old_backups, 60)
    follow(system, "BackupTooOld", "backup.sh now")
    ends(system, "BackupTooOld")
    system.kill(system.containers("help")[0], system.containers("postgres")[1])
    fires(system, "CopyMissing", "PostgresAlone")
    shown(system, "PostgresAlone")
    follow(system, "PostgresAlone", "up -d")
    ends(system, "CopyMissing", "PostgresAlone")
    system.kill(*system.containers("monitor"))
    fires(system, "MonitorDown")
    follow(system, "MonitorDown", "up -d")
    ends(system, "MonitorDown")


@pytest.mark.parametrize("cut", ["the leader", "the follower"])
def test_postgres_loses_its_network(system, cut):
    """Exactly one copy leads afterwards, the reachable one, and no booking is lost or doubled."""
    trip = system.new_trip()
    system.clear_bookings()
    trip.say_all(START)
    leader = system.roller.leader()
    follower = {"postgres-1": "postgres-2", "postgres-2": "postgres-1"}[leader]
    with system.cut_off(leader if cut == "the leader" else follower):
        status = trip.say_like_the_page(NAME, 60)["status"]
        fires(system, "PostgresAlone")
        assert system.roller.leader() == (follower if cut == "the leader" else leader)
        for text in FINISH:
            status = trip.say_like_the_page(text, 60)["status"]
    assert status["outcome"] == "completed"
    assert sorted(system.bookings()) == sorted((k, c, "confirmed") for k, c in status["bookings"].items())
    ends(system, "PostgresAlone")


def test_the_rules_with_their_real_times():
    print(run("docker", "run", "--rm", "-v", f"{MONITORING.as_posix()}:/m:ro",
              "-v", f"{(HERE / 'rules_test.yml').as_posix()}:/t/rules_test.yml:ro",
              "--entrypoint", "promtool", "prom/prometheus:v3.17.0", "test", "rules", "/t/rules_test.yml"))
