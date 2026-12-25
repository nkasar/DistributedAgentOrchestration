"""`python main.py web`: Temporal + worker + specialists + web UI in one process.

By default it starts a throwaway local Temporal dev server (SQLite file if you
pass --db-file), so a single container can host the whole demo. Point it at a
real Temporal server with --address, and run the worker separately with
--no-worker (that worker then posts live events to /internal/events).
"""
from __future__ import annotations

import signal

import uvicorn
from temporalio.client import Client

from .. import telemetry
from ..config import Settings
from ..stopping import FINISH_SECONDS
from ..eventlog import with_log
from ..events import EventHub, EventTracer
from ..temporal.cli import schedule_reconciliation
from ..temporal.worker import build_remotes, make_worker
from .app import create_app


def _warm_up_help_desk(settings: Settings) -> None:
    """Open the vector store (and download the embedding models on the very first run) in
    the background, so the first question in the chat does not wait for it."""
    import logging
    import threading

    from ..agents.help_agent import shared_knowledge_base

    def warm() -> None:
        try:
            shared_knowledge_base(settings)
        except Exception as e:  # the help desk then reports the problem on first use
            logging.getLogger(__name__).warning("Help Desk warm-up failed: %s", e)

    threading.Thread(target=warm, name="help-desk-warm-up", daemon=True).start()


async def run_web(args, settings: Settings, tracer) -> None:
    telemetry.setup("web")
    hub = EventHub()
    sink = with_log(hub, settings.database_url)
    env = None
    if args.address:
        # Lazy: the page also starts, and says what is wrong, while Temporal is down. A
        # worker in this process needs the connection at once.
        client = await Client.connect(args.address, lazy=args.no_worker)
        where = args.address
    else:
        from temporalio.testing import WorkflowEnvironment
        print("Starting an embedded Temporal dev server"
              + ("..." if args.temporal_bin else " (first run downloads the Temporal CLI)..."))
        env = await WorkflowEnvironment.start_local(
            ui=args.temporal_ui, ui_port=8233 if args.temporal_ui else None,
            dev_server_database_filename=args.db_file,
            dev_server_existing_path=args.temporal_bin)
        client = env.client
        where = "embedded dev server" + (f" (history in {args.db_file})" if args.db_file else " (in memory)")
        if args.temporal_ui:
            print("Temporal Web UI: http://localhost:8233")

    allow_claude = args.orchestrator == "claude" or args.allow_claude
    app = create_app(client, hub, orchestrator=args.orchestrator, idle_timeout=args.idle_timeout,
                     allow_claude=allow_claude, settings=settings,
                     accept_external_events=args.no_worker)  # ingest only needed for a separate worker
    server = uvicorn.Server(uvicorn.Config(app, host=args.host, port=args.port, log_level="warning",
                                           timeout_graceful_shutdown=int(FINISH_SECONDS)))
    app.state.stopping = lambda: server.should_exit     # ends the open event streams
    # uvicorn repeats the signal when it is done; the worker below must still stop cleanly
    signal.signal(signal.SIGTERM, lambda *_: None)
    print(f"Web chat: http://{args.host}:{args.port}   (Temporal: {where}; "
          f"orchestrator: {args.orchestrator}{', Claude selectable' if allow_claude else ''})")
    try:
        if args.no_worker:
            await server.serve()
        else:
            remotes = build_remotes(settings, args.flight_url, args.hotel_url,
                                    EventTracer(sink, tracer), help_url=args.help_url)
            if "help" in remotes and not args.help_url:
                print("Help Desk Agent (RAG) enabled: answers "
                      + ("with Claude Sonnet" if settings.rag_uses_llm else "by quoting the help guide (offline)"))
                _warm_up_help_desk(settings)
            async with make_worker(client, remotes, settings=settings, sink=sink):
                await schedule_reconciliation(client, settings)
                await server.serve()
    finally:
        if env is not None:
            await env.shutdown()
