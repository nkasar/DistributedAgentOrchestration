"""Two regions: start them, move from one to the other, and bring a lost one back.

    python deploy/geo/region.py start           region a works, region b follows it
    python deploy/geo/region.py status
    python deploy/geo/region.py switch b        planned: stops a, loses nothing, a becomes the copy
    python deploy/geo/region.py takeover b      a is lost or can't be reached: b works from now on.
                                                Never contacts a. The last seconds may be missing in
                                                b's database; b gets the bookings back from the supplier
    python deploy/geo/region.py rebuild a       make a the copy, after b has taken over
    python deploy/geo/region.py stop            stop everything, keep the data

Only a person can decide on a takeover: from here, "a is dead" and "the connection is cut" look the
same. The supplier accepts only one region at a time, so even a wrong decision books nothing twice.
Every command can be repeated if it stops halfway. See docs/REGIONS.md.
"""
from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
from pathlib import Path
from typing import Any, Callable

HERE = Path(__file__).resolve().parent
DISTRIBUTED = HERE.parent / "distributed" / "docker-compose.yml"
POSTGRES = ("postgres-1", "postgres-2")
OTHER = {"a": "b", "b": "a"}
START_AS = {"a": "main", "b": "copy"}        # only for the very first start; never changes
SERVES = ("web", "worker", "gateway")       # with everything they need; the rest can come later


class Geo:
    def __init__(self, name: str = "", more: tuple[str, ...] = (), say: Callable[..., None] = print):
        """``more``: Compose files on top, for the tests: (for the world, for the regions)."""
        self.name = name or os.environ.get("A2A_GEO", "travel-geo")
        self._more, self._say = more, say

    # ------------------------------------------------------------- tools
    def _run(self, files: list[Path | str], project: str, args: tuple[str, ...], env: dict[str, str],
             timeout: float, stdin: str | None = None) -> str:
        command = ["docker", "compose", "-p", project, *(x for f in files for x in ("-f", str(f))), *args]
        done = subprocess.run(command, capture_output=True, text=True, encoding="utf-8", timeout=timeout,
                              input=stdin, env={**os.environ, "A2A_GEO": self.name, **env})
        if done.returncode:
            raise RuntimeError(f"{' '.join(command)}\n{done.stdout[-1500:]}\n{done.stderr[-1500:]}")
        return done.stdout.strip()

    def world(self, *args: str, timeout: float = 120) -> str:
        return self._run([HERE / "world.yml", *self._more[:1]], f"{self.name}-world", args, {}, timeout)

    def region(self, region: str, *args: str, timeout: float = 120, stdin: str | None = None) -> str:
        key = os.environ.get(f"A2A_SUPPLIER_KEY_{region.upper()}", f"example-supplier-{region}")
        return self._run([DISTRIBUTED, HERE / "region.yml", *self._more[1:]], f"{self.name}-{region}", args, {
            "A2A_REGION": region, "A2A_OTHER_REGION": OTHER[region], "A2A_START_AS": START_AS[region],
            "A2A_PORTS": os.environ.get("A2A_GEO_PORTS", "82") + {"a": "1", "b": "2"}[region], "A2A_SUPPLIER_KEY": key}, timeout, stdin)

    def _network(self, action: str) -> int:
        """The connection between the databases of the two regions."""
        return subprocess.run(["docker", "network", action, f"{self.name}-link"], capture_output=True).returncode

    def _wait(self, what: str, probe: Callable[[], Any], seconds: float) -> Any:
        until = time.monotonic() + seconds
        while True:
            try:
                found = probe()
            except (RuntimeError, subprocess.TimeoutExpired):
                found = None
            if found:
                return found
            if time.monotonic() > until:
                raise SystemExit(f"Stopped: {what} did not work within {seconds:.0f} s. "
                                 "Repeat the command when the cause is fixed.")
            time.sleep(0.5)

    def ha(self, region: str, *command: str) -> str:
        """ha.sh in a copy of Postgres that runs."""
        for service in POSTGRES:
            try:
                return self.region(region, "exec", "-T", service, "bash", "/etc/ha/ha.sh", *command)
            except RuntimeError as e:
                error = e
        raise error

    def is_copy(self, region: str) -> bool:
        return self._cat(region, "role") == "copy"

    def _cat(self, region: str, file: str) -> str:
        for service in POSTGRES:
            try:
                return self.region(region, "exec", "-T", service, "sh", "-c", f"cat /cluster/{file} 2>/dev/null || true")
            except RuntimeError as e:
                error = e
        raise error

    def sql(self, region: str, query: str, database: str = "travel") -> str:
        """As the administrator, on the copy that leads."""
        port = "5433" if self.is_copy(region) else "5432"
        return self.region(region, "exec", "-T", self._cat(region, "leader"), "psql", "-X", "-q", "-At", "-v",
                           "ON_ERROR_STOP=1", "-U", "travel", "-p", port, "-d", database, stdin=query)

    def account(self) -> dict[str, Any]:
        """Which region may book, as the supplier sees it."""
        return json.loads(self.world("exec", "-T", "supplier", "python", "main.py", "supplier-account"))

    def _put_in_charge(self, region: str, number: int) -> None:
        self.world("exec", "-T", "supplier", "python", "main.py", "supplier-account",
                   "--region", region, "--number", str(number))

    def visitors(self, region: str | None = None) -> str:
        """Where the door sends people, or send them to ``region``."""
        if region:
            self.world("exec", "-T", "door", "sh", "-c",
                       f"echo 'set $region {region};' > /door/region.conf && nginx -s reload")
        return self.world("exec", "-T", "door", "sh", "-c", "cut -d' ' -f3 /door/region.conf").strip(";\n")

    # ---------------------------------------------------------- commands
    def start(self, build: bool = True) -> None:
        if build:
            self._say("Building ...")
            self.region("a", "build", timeout=1800)
        self.world("up", "-d", "--wait")
        if self._network("inspect"):
            self._network("create")
        main = self.account()["region"]
        if main is None:
            main = "a"
            self._put_in_charge(main, 1)
        self._say(f"Starting region {main} ...")
        self.region(main, "up", "-d", "--wait", timeout=400)
        if self.is_copy(main):
            raise SystemExit(f"Region {main} is in charge, but its database is still a copy. "
                             f"Finish the takeover: region.py takeover {main}")
        copy = OTHER[main]
        self.region(copy, "up", "-d", "--no-deps", *POSTGRES)
        if self._wait(f"region {copy}", lambda: self._cat(copy, "role"), 60) == "copy":
            self._follow(copy)
        self.status()

    def _follow(self, region: str) -> None:
        """Run the databases of ``region`` as a copy, and nothing else."""
        self.region(region, "up", "-d", "--no-deps", *POSTGRES)
        self._wait(f"copying to region {region}", lambda: ", connected" in f", {self._connected(region)}", 300)
        self._say(f"Region {region} has a copy of all data and follows.")

    def _connected(self, region: str) -> str:
        return "connected" if " connected" in self.ha(region, "status") else ""

    def status(self) -> None:
        account = self.account()
        self._say(f"In charge: region {account['region']} (number {account['number']}). "
                  f"Visitors go to region {self.visitors()}.")
        for region in OTHER:
            try:
                state = self.ha(region, "status")
                old = not self.is_copy(region) and region != account["region"]
                self._say(f"Region {region}: " + (f"REPLACED, may not book. Next: region.py rebuild {region}"
                                                  if old else state))
            except RuntimeError:
                self._say(f"Region {region}: not running")

    def takeover(self, to: str) -> None:
        began = time.monotonic()

        def step(what: str) -> None:
            self._say(f"{time.monotonic() - began:4.0f} s  {what}")
        self.region(to, "up", "-d", "--no-deps", "--no-recreate", *POSTGRES)
        self._wait(f"the database of region {to}", lambda: self.sql(to, "SELECT number FROM region.state"), 60)
        # 1. From here on the supplier refuses the other region, wherever it is and whatever it thinks
        account = self.account()
        if account["region"] != to:
            number = max(account["number"], int(self.sql(to, "SELECT number FROM region.state"))) + 1
            self._put_in_charge(to, number)
        else:
            number = account["number"]
        step(f"The supplier takes orders only from region {to} now (number {number}).")
        # 2. The database. Region a's Temporal servers are in it, too; b must not look for them
        if self.is_copy(to):
            step(f"State of the copy: {self.ha(to, 'status')}")
            self.ha(to, "become", "main")
            self._wait(f"the database of region {to}", lambda: self.sql(
                to, "SELECT 1 WHERE NOT pg_is_in_recovery()"), 90)
        self.sql(to, f"UPDATE region.state SET number = {number}, in_charge = '{to}', replaced_by = NULL,"
                     f" since = now() WHERE number < {number};")
        if not self.region(to, "ps", "-q", "temporal"):
            self.sql(to, "DELETE FROM cluster_membership", "temporal")
        step(f"The database of region {to} works.")
        # 3. The services. The agents take no call before they have compared bookings with the supplier
        self._wait(f"starting region {to}", lambda: self.region(
            to, "up", "-d", "--wait", *SERVES, timeout=240) or True, 240)
        step("Temporal, workers, agents and web work; the agents have compared their bookings.")
        # 4. New visitors last
        self.visitors(to)
        step(f"Visitors go to region {to}.")
        self.region(to, "up", "-d", "--wait", timeout=300)
        self._say(self.region(to, "exec", "-T", "worker", "python", "main.py", "temporal-reconcile", "--min-age", "60"))
        step(f"Done. There is no copy now. When region {OTHER[to]} is back: region.py rebuild {OTHER[to]}")

    def switch(self, to: str) -> None:
        old = OTHER[to]
        if self.account()["region"] == to:
            raise SystemExit(f"Region {to} is in charge already.")
        if not (self.is_copy(to) and self._connected(to)):
            raise SystemExit(f"Region {to} does not follow region {old}, so changes would be lost.")
        self._say(f"Stopping the services of region {old} ...")
        self._stop_services(old)
        last = self.sql(old, "SELECT pg_current_wal_lsn()")
        try:
            self._wait(f"copying the last changes to region {to}", lambda: self.sql(
                to, f"SELECT 1 WHERE pg_last_wal_replay_lsn() >= '{last}'"), 60)
        except SystemExit:
            self._say(f"Region {to} did not get everything, so region {old} goes on.")
            self.region(old, "up", "-d", "--wait", timeout=300)
            raise
        self.takeover(to)
        self.rebuild(old)

    def _stop_services(self, region: str) -> None:
        running = set(self.region(region, "ps", "--services").split()) - set(POSTGRES)
        if running:
            self.region(region, "stop", *sorted(running), timeout=200)

    def rebuild(self, region: str) -> None:
        main = OTHER[region]
        if self.account()["region"] != main or self.is_copy(main):
            raise SystemExit(f"Region {main} is not in charge, so region {region} can't become its copy.")
        self._stop_services(region)
        self.region(region, "up", "-d", "--no-deps", *POSTGRES)
        if not self.is_copy(region):
            self._wait(f"the old database of region {region}", lambda: self.sql(region, "SELECT 1"), 90)
            self._say(f"{self._merge_events(region, main)} events that only region {region} had are kept in "
                      f"the event log.")
            self.ha(region, "become", "copy")
        self._follow(region)

    def _merge_events(self, old: str, main: str) -> int:
        """The event log has no conflicts: every event has its own ID, and none is ever changed."""
        since = self.sql(main, "SELECT since - interval '1 day' FROM region.state")
        rows = self.sql(old, "COPY (SELECT trip_id, type, body::jsonb || '{\"region\": \"%s\"}', created_at"
                             " FROM trips.trip_events WHERE created_at > '%s') TO STDOUT;" % (old, since))
        before = "SELECT count(*) FROM trips.trip_events;\n"
        counts = self.sql(main, before + "CREATE TEMP TABLE old (trip_id text, type text, body jsonb, at timestamptz);\n"
                          "COPY old FROM STDIN;\n" + (rows + "\n" if rows else "") + "\\.\n"
                          "INSERT INTO trips.trip_events (trip_id, type, body, created_at)"
                          " SELECT o.trip_id, o.type, o.body, o.at FROM old o WHERE NOT EXISTS (SELECT FROM"
                          " trips.trip_events e WHERE e.trip_id = o.trip_id AND e.body->>'id' = o.body->>'id')"
                          " ORDER BY o.at;\n" + before).split()
        return int(counts[-1]) - int(counts[0])

    def stop(self) -> None:
        for region in OTHER:
            self.region(region, "stop", timeout=200)
        self.world("stop")

    def delete(self) -> None:
        """For the tests."""
        for region in OTHER:
            self.region(region, "down", "-v", "--timeout", "1", timeout=200)
        self.world("down", "-v", "--timeout", "1")
        self._network("rm")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("start", "status", "stop"):
        commands.add_parser(name)
    for name in ("switch", "takeover", "rebuild"):
        commands.add_parser(name).add_argument("region", choices=sorted(OTHER))
    args = parser.parse_args()
    geo = Geo()
    try:
        getattr(geo, args.command)(*([args.region] if "region" in args else []))
    except (RuntimeError, subprocess.TimeoutExpired) as e:
        sys.exit(f"Stopped: {e}\nRepeat the command when the cause is fixed.")


if __name__ == "__main__":
    main()
