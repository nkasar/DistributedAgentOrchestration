"""Restarts or upgrades the running system one container at a time, so that trips go on.

    python deploy/distributed/roll.py               restart everything
    python deploy/distributed/roll.py web worker    only these services
    python deploy/distributed/roll.py --upgrade     build the new version, check that running trips
                                                    survive it, and replace every container

It goes on only when the container is healthy again, and with Postgres only when both copies
have all data. If something doesn't come back, it stops there: the other copies keep working.
"""
from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
# the database first, because the others need it; the door last
ORDER = ["postgres", "temporal", "flight", "hotel", "help", "worker", "web",
         "backup", "monitor", "prometheus", "alertmanager", "temporal-ui", "jaeger", "gateway"]
ONE_COPY = {"backup", "monitor", "prometheus", "alertmanager", "temporal-ui", "jaeger", "gateway"}


class Roller:
    def __init__(self, compose: list[str], say=print):
        self._compose, self._say = compose, say

    @staticmethod
    def _run(*cmd: str, timeout: float = 120) -> str:
        done = subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8", timeout=timeout)
        if done.returncode:
            raise RuntimeError(f"{' '.join(cmd)}\n{done.stdout[-1500:]}\n{done.stderr[-1500:]}")
        return done.stdout.strip()

    def compose(self, *args: str, timeout: float = 120) -> str:
        return self._run(*self._compose, *args, timeout=timeout)

    def containers(self, service: str) -> list[str]:
        """Names of the running containers. Postgres: the follower first."""
        if service == "postgres":
            leader = self.leader()
            return [name for s in sorted(("postgres-1", "postgres-2"), key=lambda s: s == leader)
                    for name in self.containers(s)]
        lines = self.compose("ps", "--format", "json", service).splitlines()
        return sorted(json.loads(line)["Name"] for line in lines if line.strip())

    def postgres_state(self) -> tuple[str, bool]:
        """(who leads, whether every commit is on both copies)."""
        for service in ("postgres-1", "postgres-2"):
            try:
                text = self.compose("exec", "-T", service, "bash", "/etc/ha/ha.sh", "status")
            except RuntimeError:
                continue
            return text.split("leader: ")[1].split(",")[0], text.endswith(": on")
        raise RuntimeError("no copy of Postgres is running")

    def leader(self) -> str:
        return self.postgres_state()[0]

    def _wait(self, what: str, probe, timeout: float = 90) -> None:
        until = time.monotonic() + timeout
        while not probe():
            if time.monotonic() > until:
                raise SystemExit(f"Stopped: {what} did not work within {timeout:.0f} s. "
                                 "The other copies are untouched.")
            time.sleep(0.5)

    def _healthy(self, name: str) -> bool:
        try:
            state = json.loads(self._run("docker", "inspect", "-f", "{{json .State}}", name))
        except RuntimeError:
            return False
        health = state.get("Health")
        return state["Running"] and (health is None or health["Status"] == "healthy")

    def replace(self, service: str, name: str, upgrade: bool) -> None:
        began = time.monotonic()
        self._run("docker", "stop", name)       # waits until running work is finished
        if upgrade:
            real = next(s for s in ("postgres-1", "postgres-2") if s in name) \
                if service == "postgres" else service
            self._run("docker", "rm", name)
            others = self.containers(real)
            self.compose("up", "-d", "--no-deps", "--no-recreate", real)    # fills the gap
            # Compose may give it another number
            self._wait(f"the new {service}", lambda: set(self.containers(real)) - set(others))
            [name] = set(self.containers(real)) - set(others)
        else:
            self._run("docker", "start", name)
        self._wait(name, lambda: self._healthy(name))
        if service == "postgres":
            self._wait("copying to the other Postgres", lambda: self.postgres_state()[1])
        if service not in ONE_COPY:
            time.sleep(3)           # until the others have noticed it
        self._say(f"{name}: {'replaced' if upgrade else 'restarted'} in {time.monotonic() - began:.0f} s")

    def roll(self, services: list[str], upgrade: bool = False) -> None:
        if upgrade:
            self._say("Building the new version ...")
            self.compose("build", timeout=1800)
            print(self.compose("run", "--rm", "--no-deps", "-T", "worker", "python", "main.py",
                               "temporal-replay", "--address", "temporal:7233", timeout=600))
            for job in ("db-setup", "temporal-schema"):
                self.compose("run", "--rm", "--no-deps", "-T", job)
        for service in services:
            names = self.containers(service)
            if len(names) < 2 and service not in ONE_COPY:
                raise SystemExit(f"Stopped: only {len(names)} copy of {service} is running, so "
                                 "restarting it would cause an outage. Start the others first.")
            if upgrade and not names:       # new in this version
                self.compose("up", "-d", "--no-deps", "--wait", service)
                self._say(f"{service}: started for the first time")
            for name in names:
                self.replace(service, name, upgrade)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("services", nargs="*", metavar="service", help=f"of {', '.join(ORDER)}")
    parser.add_argument("--upgrade", action="store_true")
    args = parser.parse_args()
    if unknown := set(args.services) - set(ORDER):
        parser.error(f"unknown: {', '.join(sorted(unknown))}")
    try:
        Roller(["docker", "compose", "-f", str(HERE / "docker-compose.yml")]).roll(
            [s for s in ORDER if not args.services or s in args.services], args.upgrade)
    except RuntimeError as e:
        sys.exit(f"Stopped: {e}")


if __name__ == "__main__":
    main()
