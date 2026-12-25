"""Web chat UI backed by TripWorkflow.

The browser never talks to Temporal directly:

    browser --POST /api/trips/{id}/messages--> FastAPI --Update chat(text)--> TripWorkflow
    browser <--SSE /api/trips/{id}/events---- EventHub <--emit-- activities (A2A traffic, tokens)

The POST returns the final reply (the Update result). The SSE stream shows what
happens *during* the turn: every A2A message between agents and, with the
Claude orchestrator, the reply text as it streams.
"""
from __future__ import annotations

import asyncio
import json
import uuid
from datetime import timedelta
from pathlib import Path
from typing import Any

from fastapi import FastAPI, Header, HTTPException, Request
from fastapi.responses import FileResponse, JSONResponse, Response, StreamingResponse
from pydantic import BaseModel, Field
from temporalio.client import Client, WorkflowUpdateFailedError
from temporalio.service import RPCError, RPCStatusCode

from .. import metrics, telemetry
from ..auth import TokenTable
from ..config import Settings
from ..eventlog import EventLog, LoggingSink, follow
from ..events import EventHub, new_event
from ..storage import StorageError
from ..temporal.cli import say, start_trip
from ..temporal.workflow import TASK_QUEUE, Decision, TripWorkflow
from .health import Health, SystemDown

# After a worker's crash, Temporal waits about 10 seconds for it before it asks another one.
QUERY_SECONDS = 20
STATIC = Path(__file__).parent / "static"


class NewTrip(BaseModel):
    orchestrator: str | None = Field(default=None, pattern="^(rules|claude)$")


class ChatIn(BaseModel):
    text: str = Field(min_length=1, max_length=2000)
    # chosen by the browser: sending the same message again returns the first reply
    message_id: str | None = Field(default=None, pattern=r"^[A-Za-z0-9-]{8,64}$")


class DecisionIn(BaseModel):
    request_id: str = Field(max_length=100)
    approved: bool


def create_app(temporal: Client, hub: EventHub, *, orchestrator: str = "rules",
               idle_timeout: int = 1800, task_queue: str = TASK_QUEUE,
               allow_claude: bool = False, accept_external_events: bool = False,
               settings: Settings | None = None) -> FastAPI:
    settings = settings or Settings()
    approvers = TokenTable(settings.approvers)
    event_log = EventLog(settings.database_url) if settings.database_url else None
    sink = LoggingSink(hub, event_log) if event_log else hub
    app = FastAPI(title="Agent-to-Agent Travel", docs_url="/api/docs")
    hub.bind(asyncio.get_running_loop())   # create_app is called from the server's event loop

    health = Health(temporal, settings.database_url, settings.takeover_seconds, settings.region)
    app.state.stopping = lambda: False      # the server's own word (web/server.py)
    app.state.tasks = []        # keep references, or the tasks may be garbage collected
    if event_log:
        app.state.tasks.append(asyncio.create_task(follow(event_log, hub)))
    if settings.takeover_seconds:
        app.state.tasks.append(asyncio.create_task(health.watch()))

    @app.exception_handler(SystemDown)
    async def system_down(_: Request, e: SystemDown) -> JSONResponse:
        return JSONResponse({"detail": str(e)}, 503, {"Retry-After": "5"})

    def refused(e: RPCError, status: int = 409) -> Exception:
        """Temporal said no, or it (or every worker) didn't answer. The two must not be mixed
        up: the page gives up a trip that is unknown, and keeps one that is out of reach."""
        if e.status in (RPCStatusCode.NOT_FOUND, RPCStatusCode.INVALID_ARGUMENT,
                        RPCStatusCode.FAILED_PRECONDITION):
            return HTTPException(status, f"trip is closed or unknown: {e.message}")
        return SystemDown()

    async def emit(trip_id: str, type_: str, **fields: Any) -> None:
        await asyncio.to_thread(sink.emit, trip_id, new_event(type_, **fields))

    def handle(trip_id: str):
        return temporal.get_workflow_handle_for(TripWorkflow.run, trip_id)

    async def status_of(trip_id: str) -> dict[str, Any]:
        try:
            status = await health.guard(lambda: handle(trip_id).query(
                TripWorkflow.status, rpc_timeout=timedelta(seconds=QUERY_SECONDS)))
            return {**status, "trace_id": telemetry.trace_id_of(trip_id)}
        except RPCError as e:
            raise refused(e, 404) from e

    @app.get("/")
    async def index() -> FileResponse:
        return FileResponse(STATIC / "index.html")

    @app.get("/api/config")
    async def config() -> dict[str, Any]:
        return {"orchestrator": orchestrator, "claude_available": allow_claude,
                "approvals": bool(approvers)}

    @app.post("/api/trips")
    async def new_trip(body: NewTrip | None = None) -> dict[str, Any]:
        mode = (body.orchestrator if body and body.orchestrator else orchestrator)
        if mode == "claude" and not allow_claude:
            raise HTTPException(400, "Claude orchestrator is not enabled on this server")
        trip_id = f"web-{uuid.uuid4().hex[:10]}"
        try:
            await health.guard(lambda: start_trip(temporal, trip_id, idle_timeout, task_queue=task_queue,
                                          orchestrator=mode, settings=settings))
        except RPCError as e:
            raise refused(e) from e
        return {"trip_id": trip_id, "orchestrator": mode}

    @app.get("/api/trips/{trip_id}")
    async def get_trip(trip_id: str) -> dict[str, Any]:
        return await status_of(trip_id)

    @app.get("/api/trips/{trip_id}/transcript")
    async def transcript(trip_id: str) -> dict[str, Any]:
        """The trip's chat and A2A events, for re-rendering after a reload. They come from the
        event log if there is one, otherwise from this process's memory."""
        await status_of(trip_id)  # 404 for unknown trips
        if event_log:
            try:
                return {"events": await asyncio.to_thread(event_log.history, trip_id)}
            except StorageError:
                pass
        return {"events": hub.history(trip_id)}

    @app.post("/api/trips/{trip_id}/messages")
    async def send(trip_id: str, body: ChatIn,
                   x_request_id: str | None = Header(default=None, pattern=r"^[A-Za-z0-9-]{8,64}$")
                   ) -> dict[str, Any]:
        with metrics.turn():
            return await answer(trip_id, body, x_request_id)

    async def answer(trip_id: str, body: ChatIn, x_request_id: str | None) -> dict[str, Any]:
        if not await health.usable("temporal"):     # before the message is shown as received
            raise SystemDown
        if not await health.usable("database"):     # the agents would find out too, but slowly
            raise SystemDown("database")
        health.refuse_if_replaced()
        # the gateway keeps its id when it passes a request on to another copy of this server
        message_id = body.message_id or x_request_id or uuid.uuid4().hex
        # the same event ids for a repeated message, so that the page shows it once
        await emit(trip_id, "user", text=body.text, id=f"{message_id}:user")
        try:
            with telemetry.span("chat message", trip_id=trip_id):
                reply = await health.guard(
                    lambda: say(handle(trip_id), body.text, message_id))
        except WorkflowUpdateFailedError as e:
            raise HTTPException(400, f"update rejected: {e.cause or e}") from e
        except RPCError as e:
            raise refused(e) from e
        await emit(trip_id, "reply", text=reply, id=f"{message_id}:reply")
        return {"reply": reply, "status": await status_of(trip_id)}

    @app.post("/api/trips/{trip_id}/decision")
    async def decide(trip_id: str, body: DecisionIn,
                     authorization: str | None = Header(default=None)) -> dict[str, Any]:
        """Approve or reject the waiting booking. Needs an approver's token (A2A_APPROVERS):
        the traveller must not be able to approve their own booking."""
        approver = approvers.authenticate(authorization)
        if approver is None:
            raise HTTPException(401, "a valid approver code is required",
                                headers={"WWW-Authenticate": "Bearer"})
        try:
            with telemetry.span("approval decision", trip_id=trip_id, approved=body.approved):
                reply = await health.guard(lambda: handle(trip_id).execute_update(
                    TripWorkflow.decide, Decision(body.request_id, body.approved, approver.name)),
                    again=False)
        except WorkflowUpdateFailedError as e:
            raise HTTPException(409, "no such request is waiting for approval") from e
        except RPCError as e:
            raise refused(e) from e
        await emit(trip_id, "decision", approved=body.approved, by=approver.name, text=reply)
        return {"reply": reply, "status": await status_of(trip_id)}

    @app.post("/api/trips/{trip_id}/cancel")
    async def cancel(trip_id: str) -> dict[str, Any]:
        try:
            reply = await health.guard(
                lambda: handle(trip_id).execute_update(TripWorkflow.cancel_trip), again=False)
        except RPCError as e:
            raise refused(e) from e
        await emit(trip_id, "reply", text=reply)
        return {"reply": reply, "status": await status_of(trip_id)}

    @app.get("/api/trips/{trip_id}/events")
    async def events(trip_id: str, request: Request) -> StreamingResponse:
        async def stream():
            yield ": connected\n\n"
            agen = hub.subscribe(trip_id)
            sent, quiet = set(), 0
            if event_log:       # what the page missed while it moved here from another copy
                try:
                    for event in await asyncio.to_thread(event_log.history, trip_id, 200):
                        sent.add(event.get("id"))
                        yield f"data: {json.dumps(event)}\n\n"
                except StorageError:
                    pass
            nxt = asyncio.ensure_future(agen.__anext__())
            try:
                while not await request.is_disconnected():
                    done, _ = await asyncio.wait({nxt}, timeout=1)
                    if app.state.stopping():
                        return          # the page comes back, and reaches another copy
                    if not done:
                        quiet += 1
                        if quiet % 15 == 0:
                            yield ": keep-alive\n\n"
                        continue
                    event = nxt.result()
                    if event.get("id") not in sent or event.get("id") is None:
                        yield f"data: {json.dumps(event)}\n\n"
                    nxt = asyncio.ensure_future(agen.__anext__())
            finally:
                nxt.cancel()
                await agen.aclose()
        return StreamingResponse(stream(), media_type="text/event-stream",
                                 headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})

    if accept_external_events:
        # Only registered when the worker runs elsewhere (web --no-worker). The worker writes
        # to the event log itself, so these events only go to the open pages.
        workers = TokenTable(f"worker:{settings.events_token}:" if settings.events_token else "")

        @app.post("/internal/events/{trip_id}")
        async def ingest(trip_id: str, event: dict[str, Any],
                         authorization: str | None = Header(default=None)) -> dict[str, str]:
            """Receives events from a worker running in another process (HttpEventSink)."""
            if workers and workers.authenticate(authorization) is None:
                raise HTTPException(401, "a valid worker token is required")
            hub.emit(trip_id, event)
            return {"ok": "yes"}

    @app.get("/api/health")
    async def booking_health() -> dict[str, Any]:
        """Whether something can be booked. /healthz only says that this server runs."""
        return await health.report()

    @app.get("/metrics")
    async def numbers() -> Response:
        body, kind = metrics.page()
        return Response(body, media_type=kind)

    @app.get("/healthz")
    async def healthz() -> dict[str, str]:
        return {"status": "ok"}

    return app
