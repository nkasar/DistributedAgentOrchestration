"""Drives the distributed system (Docker Compose) and breaks parts of it."""
from __future__ import annotations

import http.client
import importlib.util
import json
import os
import subprocess
import time
import urllib.error
import urllib.request
import uuid
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Callable, Iterator

import psycopg

ROOT = Path(__file__).resolve().parents[2]
# its own containers and volumes; another name lets two runs share the work
PROJECT = os.environ.get("A2A_FAILOVER_PROJECT", "travel-failover-test")
COMPOSE = ["docker", "compose", "-p", PROJECT,
           "-f", str(ROOT / "deploy/distributed/docker-compose.yml"),
           "-f", str(Path(__file__).with_name("docker-compose.test.yml"))]
spec = importlib.util.spec_from_file_location("roll", ROOT / "deploy/distributed/roll.py")
roll = importlib.util.module_from_spec(spec)
spec.loader.exec_module(roll)
START = ["Fly from New York to Paris on December 15 for 2 people, and I'll need a hotel there too.",
         "The cheapest one, please."]
NAME = "Ada Lovelace"                   # the turn that books the flight
FINISH = ["4 nights", "Option 2"]


def run(*cmd: str, timeout: float = 120) -> str:
    done = subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8", timeout=timeout)
    if done.returncode:
        raise RuntimeError(f"{' '.join(cmd)}\nexit code {done.returncode}\n{done.stdout[-2000:]}\n{done.stderr[-3000:]}")
    return done.stdout.strip()


def wait_for(what: str, probe: Callable[[], Any], timeout: float = 20) -> Any:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        found = probe()
        if found:
            return found
        time.sleep(0.2)
    raise AssertionError(f"timed out waiting for {what}")


class System:
    def __init__(self, *more: str):
        """``more``: Compose files on top of the usual ones."""
        self._compose = [*COMPOSE, *(part for f in more for part in ("-f", f))]

    def compose(self, *args: str, timeout: float = 120) -> str:
        return run(*self._compose, *args, timeout=timeout)

    def up(self) -> None:
        """Start everything; also brings back what a test has killed."""
        self.compose("up", "-d", "--wait", timeout=240)
        wait_for("both copies of Postgres", lambda: self.roller.postgres_state()[1], 60)

    @property
    def roller(self) -> "roll.Roller":
        return roll.Roller(self._compose)

    def containers(self, service: str) -> list[str]:
        """Full ids of the running containers. "postgres" is both copies, the leader first."""
        if service == "postgres":
            order = [self.roller.leader()]
            order.append("postgres-2" if order[0] == "postgres-1" else "postgres-1")
            return [c for s in order for c in self.containers(s)]
        return self.compose("ps", "-q", "--no-trunc", service).split()

    def kill(self, *containers: str) -> None:
        run("docker", "kill", "--signal", "KILL", *containers)

    @contextmanager
    def cut_off(self, service: str) -> Iterator[None]:
        """The container runs, but it has no network."""
        [container], network = self.containers(service), f"{PROJECT}_default"
        run("docker", "network", "disconnect", network, container)
        try:
            yield
        finally:
            names = ["--alias", service] + (["--alias", "postgres"] if "postgres" in service else [])
            run("docker", "network", "connect", *names, network, container)

    def _address(self, service: str, port: int) -> str:
        return self.compose("port", service, str(port))     # changes when a container restarts

    # ------------------------------------------------------------- database
    def database(self) -> psycopg.Connection:
        return psycopg.connect(f"postgresql://travel:travel@{self._address(self.roller.leader(), 5432)}/travel",
                               autocommit=True, connect_timeout=5)

    def bookings(self) -> list[tuple]:
        with self.database() as db:
            return db.execute("SELECT agent, confirmation, status FROM trips.bookings"
                              " ORDER BY created_at").fetchall()

    def clear_bookings(self) -> None:
        with self.database() as db:
            db.execute("TRUNCATE flight.bookings, hotel.bookings, help.bookings")

    # ------------------------------------------------------------ web client
    def _web(self, path: str, body: dict | None = None) -> dict:
        try:
            address = self._address("gateway", 8000)
        except RuntimeError as e:       # it is just being restarted; a browser knows the address
            raise ConnectionError(str(e)) from e
        req = urllib.request.Request(
            f"http://{address}{path}", headers={"Content-Type": "application/json"},
            data=None if body is None else json.dumps(body).encode())
        with urllib.request.urlopen(req, timeout=100) as resp:
            return json.load(resp)

    def new_trip(self) -> "Trip":
        return Trip(self, self._web("/api/trips", {})["trip_id"])


class Trip:
    def __init__(self, system: System, trip_id: str):
        self.system, self.id = system, trip_id
        self._pool = ThreadPoolExecutor(1)

    def say(self, text: str) -> dict:
        return self.system._web(f"/api/trips/{self.id}/messages", {"text": text})

    def say_like_the_page(self, text: str, patience: float = 30) -> dict:
        """The page repeats a message, with the same id, when the connection breaks or the gateway
        finds no server. Anything else is an error that the traveller would see."""
        body = {"text": text, "message_id": uuid.uuid4().hex}
        until = time.monotonic() + patience
        while True:
            try:
                return self.system._web(f"/api/trips/{self.id}/messages", body)
            except urllib.error.HTTPError as e:
                if e.code not in (502, 504) or time.monotonic() > until:
                    raise AssertionError(f"{text!r}: HTTP {e.code} {e.read()[:300]}") from e
            except (OSError, http.client.HTTPException):
                if time.monotonic() > until:
                    raise
            time.sleep(1)

    def status(self) -> dict:
        return self.system._web(f"/api/trips/{self.id}")

    def say_all(self, texts: list[str]) -> dict:
        for text in texts:
            result = self.say(text)
        return result

    def say_in_background(self, text: str) -> Future:
        return self._pool.submit(self.say, text)

    def worker_on_call(self) -> str:
        """The container of the worker that is waiting for an agent right now."""
        def probe() -> str | None:
            info = json.loads(self.system.compose(
                "exec", "-T", "web", "temporal", "workflow", "describe", "-w", self.id,
                "--address", "temporal:7233",
                "-o", "json"))
            pending = info.get("pendingActivities") or [{}]
            return pending[0].get("lastWorkerIdentity")     # "<pid>@<short container id>"
        host = wait_for("a worker to take the call", probe).split("@")[1]
        return next(c for c in self.system.containers("worker") if c.startswith(host))

    def flight_task_messages(self, text: str) -> int:
        """How often the Flight Agent has recorded this user message."""
        with self.system.database() as db:
            bodies = db.execute("SELECT t.body FROM flight.a2a_tasks t JOIN flight.bookings b"
                                " ON b.idempotency_key = t.task_id || ':book'"
                                " WHERE b.agent = 'flight' AND t.agent = 'flight'").fetchall()
        return sum(part.get("text") == text for (body,) in bodies for message in body["history"]
                   for part in message["parts"])


class Frozen:
    """A Flight Agent stopped between making a booking and saving the turn."""

    def __init__(self, system: System, db: psycopg.Connection):
        self._system, self._db = system, db
        self.booking = wait_for("the flight booking", lambda: self._db.execute(
            "SELECT confirmation FROM flight.bookings WHERE agent = 'flight'").fetchone())[0]
        self.backend, self.agent_ip = wait_for("the agent to reach its commit", lambda: self._db.execute(
            "SELECT pid, host(client_addr) FROM pg_stat_activity"
            " WHERE wait_event_type = 'Lock' AND query LIKE 'INSERT INTO a2a_tasks%'").fetchone())

    @property
    def agent(self) -> str:
        for container in self._system.containers("flight"):
            networks = json.loads(run("docker", "inspect", "-f",
                                      "{{json .NetworkSettings.Networks}}", container))
            if any(n["IPAddress"] == self.agent_ip for n in networks.values()):
                return container
        raise AssertionError(f"no flight agent at {self.agent_ip}")

    def drop_connection(self) -> None:
        assert self._db.execute("SELECT pg_terminate_backend(%s)", (self.backend,)).fetchone()[0]


@contextmanager
def frozen_after_booking(system: System, trip: Trip) -> Iterator[tuple[Frozen, Future]]:
    """Books the flight and holds the agent at the worst moment: the booking exists, and the
    turn is not saved. A table lock does that from outside, without test hooks in the agent.
    Leaving the block lets the agent, or whoever replaced it, go on."""
    blocker, watcher = system.database(), system.database()
    try:
        blocker.execute("BEGIN")
        blocker.execute("LOCK TABLE flight.a2a_tasks IN SHARE MODE")   # reads work, writes wait
        turn = trip.say_in_background(NAME)
        yield Frozen(system, watcher), turn
    finally:
        blocker.close()
        watcher.close()
