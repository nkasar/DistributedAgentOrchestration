"""Two regions on containers: lose one, cut the connection to one, and come back.

The tests share one pair of regions and run in this order. Their limits are the targets of the plan:
less than 5 s of data lost, and service again within 5 minutes of the command.
"""
import http.client
import importlib.util
import json
import os
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid

import pytest

if os.environ.get("A2A_FAILOVER_TESTS") != "1":
    pytest.skip("set A2A_FAILOVER_TESTS=1 to run the failover tests", allow_module_level=True)

from pathlib import Path  # noqa: E402

from tests.failover.system import NAME, START, run, wait_for  # noqa: E402

PORTS = os.environ.setdefault("A2A_GEO_PORTS", "83")        # next to a pair that is already up
spec = importlib.util.spec_from_file_location("region", Path(__file__).parents[2] / "deploy/geo/region.py")
region = importlib.util.module_from_spec(spec)
spec.loader.exec_module(region)
HERE = Path(__file__).parent


class Pair(region.Geo):
    def __init__(self):
        super().__init__("travel-geo-test", (str(HERE / "world.test.yml"), str(HERE / "regions.yml")))

    def containers(self, name):
        return run("docker", "ps", "-q", "--filter", f"label=com.docker.compose.project={self.name}-{name}").split()

    def web(self, path, body=None, port="00", timeout=90):
        request = urllib.request.Request(
            f"http://127.0.0.1:{PORTS}{port}{path}", headers={"Content-Type": "application/json"},
            data=None if body is None else json.dumps(body).encode())
        with urllib.request.urlopen(request, timeout=timeout) as answer:
            return json.load(answer)

    def supplied(self):
        """All bookings of the supplier, which is the truth."""
        code = ("import sqlite3, json; d = sqlite3.connect('/data/supplier.db'); print(json.dumps(d.execute("
                "'SELECT code, kind, status, trip_id, made_by, at FROM bookings ORDER BY at').fetchall()))")
        return [dict(zip(("code", "kind", "status", "trip", "by", "at"), row))
                for row in json.loads(self.world("exec", "-T", "supplier", "python", "-c", code))]

    def rows(self, where, query):
        return [line.split("|") for line in self.sql(where, query).splitlines()]


class Gone(Exception):
    """This trip was started in the last seconds before the old region was lost."""


class Travellers:
    """People who book all the time, through the door. They repeat a message like the page does, and
    otherwise answer what the trip asks, also if it asks again after a takeover."""

    def __init__(self, pair, count=4, port="00"):
        self.pair, self.port, self.trips, self.stop, self.errors = pair, port, {}, threading.Event(), []
        self.answers = []                       # when somebody got an answer
        self._threads = [threading.Thread(target=self._run, daemon=True) for _ in range(count)]
        for t in self._threads:
            t.start()

    def ask(self, path, body=None):
        while not self.stop.is_set():
            try:
                answer = self.pair.web(path, body, self.port, timeout=30)
                self.answers.append(time.time())
                return answer
            except urllib.error.HTTPError as e:
                if e.code < 500:
                    raise Gone(f"{path}: {e.code} {e.read()[:200]}") from e
            except (OSError, http.client.HTTPException, ValueError):
                pass
            time.sleep(1)
        raise InterruptedError

    def _run(self):
        while not self.stop.is_set():
            try:
                trip = self.ask("/api/trips", {})["trip_id"]
                self.trips[trip] = None
                self.book(trip)
            except InterruptedError:
                return
            except Gone as e:
                self.trips[trip] = "gone"
                print(e)
            except Exception as e:              # noqa: BLE001 - shown by the test
                self.errors.append(repr(e))

    def book(self, trip):
        reply, said = "", []
        while self.ask(f"/api/trips/{trip}")["outcome"] == "open":
            text = self.answer(reply)
            reply = self.ask(f"/api/trips/{trip}/messages", {"text": text, "message_id": uuid.uuid4().hex})["reply"]
            said.append((text, reply[:80]))
            assert len(said) < 15, said
        self.trips[trip] = "completed"

    @staticmethod
    def answer(reply):
        for asked, text in (("full name of the", NAME), ("many nights", "4 nights"),
                            ("hotel options", "Option 2"), ("flight options", "cheapest")):
            if asked in reply:
                return text
        if "one of the options" in reply:
            return "Option 2" if "Hotel Agent" in reply else "cheapest"
        return START[0]

    def finished(self):
        return len([1 for outcome in self.trips.values() if outcome == "completed"])

    def end(self):
        self.stop.set()
        for t in self._threads:
            t.join(40)


@pytest.fixture(scope="module")
def pair():
    pair = Pair()
    pair.delete()
    try:
        pair.start()
        yield pair
    finally:
        if os.environ.get("A2A_GEO_KEEP") != "1":
            pair.delete()


def check_every_trip(pair, main, travellers):
    """The promise: every trip has at most one flight and one hotel, and all records agree."""
    print(pair.region(main, "exec", "-T", "worker", "python", "main.py", "temporal-reconcile", "--min-age", "0"))
    supplied = pair.supplied()
    confirmed = [b for b in supplied if b["status"] == "confirmed"]
    kinds = [(b["trip"], b["kind"]) for b in confirmed]
    assert len(kinds) == len(set(kinds)), sorted(k for k in kinds if kinds.count(k) > 1)
    ours = pair.rows(main, "SELECT confirmation, status FROM trips.bookings ORDER BY 1")
    assert sorted([b["code"], b["status"]] for b in supplied if b["status"] == "confirmed") == [
        o for o in ours if o[1] == "confirmed"]
    have = {}
    for b in confirmed:
        have.setdefault(b["trip"], {})[b["kind"]] = b["code"]
    done = [t for t, outcome in travellers.trips.items() if outcome == "completed"]
    for trip in done:
        try:
            state = pair.web(f"/api/trips/{trip}")
        except urllib.error.HTTPError as e:     # its beginning was lost with the old region
            assert e.code == 404
            continue
        assert state["bookings"] == have.get(trip), trip
    return len(done)


def report(what, **numbers):
    line = f"{what}: " + ", ".join(f"{k} {v:.1f}" if isinstance(v, float) else f"{k} {v}" for k, v in numbers.items())
    print("\nMEASURED", line)
    if os.environ.get("A2A_GEO_RESULTS"):
        with open(os.environ["A2A_GEO_RESULTS"], "a", encoding="utf-8") as f:
            f.write(line + "\n")


def missing_in(pair, main):
    """Bookings that the database of ``main`` did not have, and got back from the supplier."""
    logs = pair.region(main, "logs", "--no-log-prefix", "flight", "hotel")
    return {line.split("supplier: ")[1].split()[0] for line in logs.splitlines() if "was missing here" in line}


def first_booking(pair, made_by, since):
    """Seconds from ``since`` to the first booking that a region made under its new number."""
    return min(b["at"] for b in pair.supplied() if b["by"] == made_by) - since


def test_losing_a_region_during_live_bookings(pair):
    people = Travellers(pair)
    try:
        wait_for("some bookings", lambda: len(pair.supplied()) >= 6, 90)
        pair.killed = pair.containers("a")
        run("docker", "kill", *pair.killed)
        command_at = time.time()
        pair.takeover("b")
        ended = people.finished()
        wait_for("more finished trips", lambda: people.finished() >= ended + 4, 90)
    finally:
        people.end()
    assert not people.errors
    newest = float(pair.sql("b", "SELECT extract(epoch FROM max(created_at)) FROM trips.trip_events"
                                 f" WHERE created_at < to_timestamp({command_at})"))
    checked = check_every_trip(pair, "b", people)
    back = first_booking(pair, "b.2", command_at)
    report("region a killed", seconds_lost_at_most=command_at - newest, back_after=back,
           recovered=len(missing_in(pair, "b")), trips=checked)
    assert command_at - newest < 5 and back < 300


def test_the_lost_region_comes_back_and_can_change_nothing(pair):
    before = pair.supplied()
    run("docker", "start", *pair.killed)            # its power is back; nobody has told it anything
    pair._wait("the database of region a", lambda: pair.sql("a", "SELECT 1"), 90)
    wait_for("region a to notice", lambda: pair.rows("a", "SELECT replaced_by FROM region.state") == [["2"]], 90)
    wait_for("its page to say so", lambda: json.dumps(health(pair)).count("another one has taken over"), 60)
    with pytest.raises(urllib.error.HTTPError) as refused:      # somebody still uses its own address
        pair.web("/api/trips", {}, port="11")
    assert refused.value.code == 503
    wait_for("its monitor to see it", lambda: 'travel_region_replaced{region="a"} 1.0' in numbers(pair, "14"), 60)
    # its open trips keep trying for a while
    time.sleep(10)
    assert [b for b in pair.supplied() if b not in before] == []
    assert pair.account() == {"region": "b", "number": 2} and pair.visitors() == "b"
    pair.rebuild("a")
    assert pair.is_copy("a") and pair.sql("a", "SELECT number, in_charge FROM region.state") == "2|b"
    assert pair.sql("b", "SELECT count(*) FROM pg_stat_replication WHERE application_name = 'region-a'") == "1"


def numbers(pair, port):
    with urllib.request.urlopen(f"http://127.0.0.1:{PORTS}{port}/metrics", timeout=10) as answer:
        return answer.read().decode()


def health(pair):
    try:
        return pair.web("/api/health", port="11")
    except urllib.error.HTTPError as e:
        return json.loads(e.read() or b"{}")


def test_only_the_connection_is_cut(pair):
    """Region b works on with its own visitors, and nobody in region a can see that. The bookings
    that b makes now are in no copy."""
    link = f"{pair.name}-link"
    # on b's side, which the takeover never touches. Compose would connect a's containers again
    leader = pair.region("b", "ps", "-q", pair._cat("b", "leader"))
    run("docker", "network", "disconnect", link, leader)
    cut_at = time.time()
    people = Travellers(pair)
    inside = Travellers(pair, count=2, port="21")       # these reach b whatever the door says
    try:
        wait_for("bookings that a has no copy of",
                 lambda: len([b for b in pair.supplied() if b["at"] > cut_at]) >= 6, 90)
        command_at = time.time()
        pair.takeover("a")
        late = [b for b in pair.supplied() if b["at"] > cut_at and b["by"] == "b.2"]
        wait_for("region b to notice", lambda: pair.rows("b", "SELECT replaced_by FROM region.state") == [["3"]], 60)
        ended = people.finished()
        wait_for("more finished trips", lambda: people.finished() >= ended + 4, 90)
    finally:
        people.end()
        inside.end()
    assert not people.errors
    supplied = pair.supplied()
    changed = [b["at"] for b in supplied if b["by"] == "a.3"]
    assert changed and max(b["at"] for b in supplied if b["by"] == "b.2") < min(changed)
    recovered = missing_in(pair, "a")
    assert {b["code"] for b in late if b["status"] == "confirmed"} <= recovered
    # trips that only b knows have ended there, or are open there: a person sees their bookings
    checked = check_every_trip(pair, "a", people)
    back = first_booking(pair, "a.3", command_at)
    report("only the connection cut", bookings_not_copied=len(late), recovered=len(recovered),
           back_after=back, trips=checked)
    assert back < 300
    run("docker", "network", "connect", "--alias", "postgres-b", link, leader)
    before = int(pair.sql("a", "SELECT count(*) FROM trips.trip_events"))
    pair.rebuild("b")
    assert pair.is_copy("b") and int(pair.sql("a", "SELECT count(*) FROM trips.trip_events")) > before


def test_planned_switch_loses_nothing(pair):
    people = Travellers(pair, count=2)
    try:
        wait_for("bookings", lambda: len(people.answers) > 10, 60)
        pair.switch("b")
        ended = people.finished()
        wait_for("more finished trips", lambda: people.finished() >= ended + 2, 90)
    finally:
        people.end()
    assert not people.errors
    logs = pair.region("b", "logs", "--no-log-prefix", "--since", "5m", "flight", "hotel")
    assert "was missing here" not in logs
    checked = check_every_trip(pair, "b", people)
    last = max(b["at"] for b in pair.supplied() if b["by"] == "a.3")
    report("planned switch", no_bookings_for=first_booking(pair, "b.4", last), trips=checked)
    assert pair.account() == {"region": "b", "number": 4} and pair.is_copy("a")
    wait_for("the monitor to see the copy", lambda: 'travel_region_copy{region="b"} 1.0' in numbers(pair, "24"), 60)

    def old_numbers():
        """Prometheus was off for a while. Its last numbers from before that must not count now."""
        query = 'travel_agent_ready{job=~"flight|hotel|help"}==0'
        return pair.web("/api/v1/query?query=" + urllib.parse.quote(query), port="25")["data"]["result"]
    wait_for("no alarm from old numbers", lambda: not old_numbers(), 90)
