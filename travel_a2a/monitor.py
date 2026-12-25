"""`python main.py monitor`: watches what no single service can see, and shows one page.

Every few seconds it asks Temporal for trips in trouble, Postgres for its copies, and the backup
folder for the newest backup, and turns the answers into metrics. Prometheus evaluates the alert
rules on them, and Alertmanager reports back here: each alert goes to the log and is kept.

The page only shows things. Repairs are commands, so that they need access to the system and carry
a name (docs/RUNBOOK.md).
"""
from __future__ import annotations

import asyncio
import html
import json
import logging
import time
import urllib.request
from pathlib import Path
from typing import Any

from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse, JSONResponse, Response
from temporalio.client import Client

from . import metrics
from .config import Settings
from .events import new_event
from .region import Region, RegionReplaced
from .temporal.attention import Attention, look

log = logging.getLogger("travel_a2a.monitor")

EVERY = 10.0                    # seconds between two looks
WATCHDOG = "Watchdog"           # an alert that always fires: it proves that alerts arrive
WATCHDOG_SILENCE = 300.0        # seconds without it that make this service unhealthy


def _gauge(name: str, text: str, *labels: str) -> Any:
    return metrics._make("gauge", name, text, *labels)


UP = _gauge("travel_dependency_up", "1 if the monitor reaches it", "name")
OPEN = _gauge("travel_trips_open", "Trips in progress")
PERSON = _gauge("travel_trips_need_person", "Trips whose rollback has given up")
UNDOING = _gauge("travel_trips_undoing", "Trips that are being undone")
OLDEST = _gauge("travel_oldest_undo_seconds", "Age of the oldest rollback that isn't finished")
STUCK = _gauge("travel_trips_stuck", "Trips whose workflow code keeps failing")
LEFT = _gauge("travel_leftover_bookings", "Findings of the last bookings check for a person")
CHECKED = _gauge("travel_bookings_check_age_seconds", "Time since the last bookings check")
COPIES = _gauge("travel_postgres_copies", "Copies of Postgres that have all or nearly all data")
SYNCED = _gauge("travel_postgres_synced", "1 if every commit is on both copies")
BACKUP = _gauge("travel_backup_age_seconds", "Age of the newest checked backup")
# with two regions only (docs/REGIONS.md)
COPY = _gauge("travel_region_copy", "1 if the other region follows", "region")
COPY_DELAY = _gauge("travel_region_copy_delay_seconds", "How far the other region is behind", "region")
REPLACED = _gauge("travel_region_replaced", "1 if another region has taken over", "region")


class Monitor:
    def __init__(self, client: Client, settings: Settings, backups: str = "",
                 alertmanager: str = ""):
        self._client, self._backups, self._alertmanager = client, backups, alertmanager
        self._began, self.watchdog_at = time.time(), time.time()
        self.found = Attention()
        self.problems: dict[str, str] = {}
        self._db = self._log = self._region = None
        if settings.database_url:
            from .eventlog import EventLog
            from .storage.postgres import Database
            self._db = Database(settings.database_url, "SELECT 1")
            self._log = EventLog(settings.database_url)
            if settings.region:
                self._region = Region(self._db, settings.region)

    # ------------------------------------------------------------------ looking
    async def _temporal(self) -> None:
        found = self.found = await look(self._client)
        undoing = found.needing("undoing")
        OPEN.set(found.open_trips)
        PERSON.set(len(found.needing("person")))
        UNDOING.set(len(undoing))
        OLDEST.set(max((t.seconds for t in undoing), default=0))
        STUCK.set(len(found.stuck))
        LEFT.set(len(found.leftovers))
        CHECKED.set(time.time() - (found.checked_at or self._began))

    def _postgres(self) -> None:
        if self._db is None:
            return
        with self._db.connect() as conn:
            states = [row[0] for row in conn.execute(
                "SELECT sync_state FROM pg_stat_replication"
                " WHERE state = 'streaming' AND application_name LIKE 'postgres-%'")]
        COPIES.set(1 + len(states))
        SYNCED.set("sync" in states)
        if self._region:
            self._look_at_regions(self._region)

    def _look_at_regions(self, region: Region) -> None:
        with self._db.connect() as conn:
            copy = conn.execute(
                "SELECT coalesce(extract(epoch FROM replay_lag), 0)::float8 FROM pg_stat_replication"
                " WHERE state = 'streaming' AND application_name LIKE 'region-%'").fetchone()
        COPY.labels(region.name).set(copy is not None)
        COPY_DELAY.labels(region.name).set(copy[0] if copy else 0)
        try:
            region.number()
            REPLACED.labels(region.name).set(0)
        except RegionReplaced:
            REPLACED.labels(region.name).set(1)

    def _backup(self) -> None:
        if self._backups:
            newest = max((f.stat().st_mtime for f in Path(self._backups).glob("*.tar.gz")), default=None)
            BACKUP.set(time.time() - (newest or self._began))

    async def look(self) -> None:
        async def one(name: str, asking: Any) -> None:
            try:
                await asyncio.wait_for(asking, 15)
                self.problems.pop(name, None)
            except Exception as e:      # whatever it is, the others must still be asked
                self.problems[name] = f"{type(e).__name__}: {e}"[:200]
                log.warning("cannot look at %s: %s", name, self.problems[name])
            UP.labels(name).set(name not in self.problems)
        await asyncio.gather(one("temporal", self._temporal()),
                             one("database", asyncio.to_thread(self._postgres)),
                             one("backups", asyncio.to_thread(self._backup)))

    async def keep_looking(self) -> None:
        while True:
            await self.look()
            await asyncio.sleep(EVERY)

    # ------------------------------------------------------------------- alerts
    def receive(self, message: dict[str, Any]) -> None:
        """What Alertmanager sends when an alert begins, goes on or ends."""
        for alert in message.get("alerts", []):
            labels, notes = alert.get("labels", {}), alert.get("annotations", {})
            name, state = labels.get("alertname", "?"), alert.get("status", "?")
            if name == WATCHDOG:
                self.watchdog_at = time.time()
                continue
            log.warning("ALERT %s: %s. %s", state, name, notes.get("summary", ""))
            if self._log:       # an audit trail, not the way to a person
                self._log.append("alerts", new_event(
                    "alert", name=name, state=state, summary=notes.get("summary", "")))

    def firing(self) -> list[dict[str, Any]] | None:
        """Alertmanager's own list. None: it can't be reached."""
        if not self._alertmanager:
            return []
        try:
            with urllib.request.urlopen(f"{self._alertmanager}/api/v2/alerts"
                                        "?active=true&inhibited=false&silenced=false", timeout=3) as r:
                return [a for a in json.load(r) if a["labels"].get("alertname") != WATCHDOG]
        except (OSError, ValueError):
            return None

    @property
    def hears_alerts(self) -> bool:
        return not self._alertmanager or time.time() - self.watchdog_at < WATCHDOG_SILENCE


PAGE = """<!doctype html><meta charset="utf-8"><meta http-equiv="refresh" content="10">
<meta name="viewport" content="width=device-width"><title>Travel Agents: what needs a person</title>
<style>body{font:15px system-ui;max-width:900px;margin:2rem auto;padding:0 1rem;color:#1d2433}
h1{font-size:1.3rem}h2{font-size:1rem;margin-top:1.8rem}li{margin:.5rem 0}code{background:#eef1f6;
padding:.1rem .3rem;border-radius:4px;overflow-wrap:anywhere}.ok{color:#16794a}.bad{color:#b3261e}
.quiet{color:#5b6475}</style><h1>What needs a person</h1>"""


def _ago(seconds: float) -> str:
    for size, unit in ((86400, "day"), (3600, "hour"), (60, "minute")):
        if seconds >= size:
            n = int(seconds // size)
            return f"{n} {unit}{'s' if n != 1 else ''}"
    return "less than a minute"


def _list(title: str, lines: list[str]) -> str:
    return f"<h2>{title}</h2><ul>" + "".join(f"<li>{x}</li>" for x in lines) + "</ul>" if lines else ""


def render(m: Monitor, alerts: list[dict[str, Any]] | None) -> str:
    esc = html.escape
    out = [PAGE]
    if alerts is None:
        out.append("<p class=bad>Alertmanager can't be reached, so alerts may be missing here.</p>")
    elif alerts:
        out.append(_list("Alerts", [
            f"<b class=bad>{esc(a['labels'].get('alertname', '?'))}</b> "
            f"{esc(a['annotations'].get('summary', ''))} <span class=quiet>Runbook: "
            f"<code>docs/RUNBOOK.md#{esc(a['labels'].get('alertname', '').lower())}</code></span>"
            for a in alerts]))
    else:
        out.append("<p class=ok>No alerts.</p>")
    if m.problems:
        out.append(_list("Can't look at", [f"{esc(k)}: {esc(v)}" for k, v in m.problems.items()]))
    out.append(_list("Trips", [
        f"<code>{esc(t.id)}</code> {'has given up' if t.needs == 'person' else 'is still trying'} "
        f"after {_ago(t.seconds)}: {esc('; '.join(t.what))}" for t in m.found.trips]))
    out.append(_list("Stuck trips", [f"<code>{esc(t)}</code>" for t in m.found.stuck]))
    out.append(_list("Bookings that no trip knows", [esc(x) for x in m.found.leftovers]))
    out.append(f"<p class=quiet>{m.found.open_trips} trips in progress. This page only shows things; "
               "<code>docs/RUNBOOK.md</code> says what to do.</p>")
    return "".join(out)


def create_monitor_app(m: Monitor) -> FastAPI:
    app = FastAPI(title="Travel monitor", docs_url=None, redoc_url=None, openapi_url=None)

    @app.get("/")
    async def index() -> HTMLResponse:
        return HTMLResponse(render(m, await asyncio.to_thread(m.firing)))

    @app.get("/metrics")
    async def numbers() -> Response:
        body, kind = metrics.page()
        return Response(body, media_type=kind)

    @app.post("/alerts")
    async def alerts(request: Request) -> dict[str, str]:
        await asyncio.to_thread(m.receive, await request.json())
        return {"ok": "yes"}

    @app.get("/healthz")
    async def healthz() -> JSONResponse:
        """Unhealthy if no alert could reach us: then silence doesn't mean that all is well."""
        return JSONResponse({"hears_alerts": m.hears_alerts}, 200 if m.hears_alerts else 503)

    return app


async def run_monitor(args: Any, settings: Settings) -> None:
    import uvicorn
    logging.basicConfig(level=logging.WARNING, format="%(asctime)s %(message)s")
    m = Monitor(await Client.connect(args.address, lazy=True), settings, args.backups, args.alertmanager)
    looking = asyncio.create_task(m.keep_looking())
    print(f"Monitor: http://{args.host}:{args.port}")
    await uvicorn.Server(uvicorn.Config(create_monitor_app(m), host=args.host, port=args.port,
                                        log_level="warning", timeout_graceful_shutdown=5)).serve()
    looking.cancel()
