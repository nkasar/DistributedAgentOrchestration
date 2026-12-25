"""CLI for distributed agent orchestration: plans with any A2A agents, and the travel example.

Any agents (docs/ANY_AGENTS.md; pip install temporalio)
  python main.py --quiet temporal-plan-demo    # three agents, one order works and one is rolled back
  python main.py temporal-plan examples/order/plan.json

Travel example
  python main.py demo                         # scripted multi-turn run, offline
  python main.py chat                         # talk to the Travel Agent yourself
  python main.py chat --transport http        # specialists served over HTTP
  python main.py --mode claude chat           # Claude-powered agents
  python main.py serve flight --port 8001     # run one agent as a standalone server
  python main.py chat --flight-url http://127.0.0.1:8001 --hotel-url http://127.0.0.1:8002

RAG help desk (LangChain + Qdrant + FastEmbed; answers with Claude Sonnet in --mode claude)
  python main.py ingest                        # help guide -> vector store (automatic on first use)
  python main.py ingest --wikivoyage           # + Wikivoyage destination guides (needs internet)
  python main.py ask "How many bags can I check in economy?"
  python main.py --rag-llm sonnet ask "Do I need a visa for Tokyo?"

Temporal engine (pip install temporalio; needs a Temporal server, e.g. `temporal server start-dev`)
  python main.py temporal-worker
  python main.py temporal-chat                 # resume later with --trip-id <id>
  python main.py temporal-demo [--hotel-down]  # self-contained, starts a local dev server
  python main.py temporal-chat --orchestrator claude   # Claude orchestrator inside the workflow

Web chat UI (pip install temporalio fastapi uvicorn)
  python main.py web                           # all-in-one: Temporal + worker + agents + UI
  python main.py web --allow-claude --temporal-ui
"""
from __future__ import annotations

import argparse
import os
import sys
import threading

from travel_a2a import Settings, Tracer, build_system

DEMO_SCRIPT = [
    "Hi! I need to fly from New York to Paris on December 15 for 2 people, "
    "and I'll need a hotel there too.",
    "The cheapest one, please.",
    "Ada Lovelace",
    "4 nights",
    "Option 2",
]


TEMPORAL = os.environ.get("TEMPORAL_ADDRESS", "localhost:7233")


def _say(who: str, text: str) -> None:
    print(f"\n{who}: {text}")


def run_demo(args, settings: Settings) -> None:
    travel, servers = _build(args, settings)
    session = "demo"
    for turn in DEMO_SCRIPT:
        _say("You", turn)
        _say("Travel Agent", travel.chat(session, turn))
    for s in servers:
        s.shutdown()


def run_chat(args, settings: Settings) -> None:
    travel, servers = _build(args, settings)
    print("Chat with the Travel Agent. Type 'quit' to exit.")
    print("Try: I want to fly from London to Tokyo on March 3 for 1 person and need a hotel.")
    try:
        while True:
            try:
                text = input("\nYou: ").strip()
            except EOFError:
                break
            if text.lower() in ("quit", "exit", "q"):
                break
            if text:
                _say("Travel Agent", travel.chat("cli", text))
    finally:
        for s in servers:
            s.shutdown()


def run_serve(args, settings: Settings) -> None:
    from travel_a2a import telemetry
    from travel_a2a.auth import TokenTable
    from travel_a2a.a2a import A2AServer
    from travel_a2a.a2a.http import make_http_server
    from travel_a2a.storage import start_following
    from travel_a2a.stopping import FINISH_SECONDS, on_stop
    from travel_a2a.agents import build_flight_agent, build_help_agent, build_hotel_agent

    builders = {"flight": build_flight_agent, "hotel": build_hotel_agent, "help": build_help_agent}
    agent = builders[args.agent](settings)
    if agent is None:
        sys.exit("The help desk needs the RAG packages: pip install -r requirements.txt "
                 "(and A2A_RAG must not be 0)")
    telemetry.setup(f"{args.agent}-agent")
    tokens = TokenTable(settings.auth_tokens)
    if not tokens and args.host not in ("127.0.0.1", "localhost", "::1"):
        print("WARNING: no A2A_AUTH_TOKENS set, so anyone who can reach this port can book and cancel.",
              file=sys.stderr)
    httpd = make_http_server(A2AServer(agent), host=args.host, port=args.port, tokens=tokens,
                             max_calls=settings.max_calls)
    print(f"{agent.card.name} listening on {agent.card.url}  "
          f"(card: {agent.card.url}.well-known/agent-card.json)  Ctrl+C to stop")
    done = threading.Event()

    def stop() -> None:
        if not httpd.finish(FINISH_SECONDS):
            print("Stopping although some calls are still running.", file=sys.stderr)
        done.set()
    on_stop(stop)
    start_following(getattr(agent, "bookings", None))
    httpd.serve_forever()
    done.wait()


def _build(args, settings: Settings):
    tracer = Tracer(enabled=not args.quiet, color=not args.no_color)
    remote = None
    if getattr(args, "flight_url", None) or getattr(args, "hotel_url", None):
        if not (args.flight_url and args.hotel_url):
            sys.exit("--flight-url and --hotel-url must be given together")
        remote = {"flight": args.flight_url, "hotel": args.hotel_url}
        if getattr(args, "help_url", None):
            remote["help"] = args.help_url
    return build_system(settings, tracer, transport=args.transport, remote_urls=remote)


def _require_rag() -> None:
    from travel_a2a import rag
    if not rag.available():
        sys.exit("RAG packages missing. Install: pip install -r requirements.txt")


def run_ingest(args, settings: Settings) -> None:
    _require_rag()
    from travel_a2a.rag.loaders import WikivoyageLoader, load_help_guides
    from travel_a2a.rag.store import ingest, open_knowledge_base

    print(f"Vector store: {settings.rag_dir} (embeddings: {settings.embed_model}, "
          f"{'hybrid dense + BM25' if settings.rag_hybrid else 'dense'})")
    kb = open_knowledge_base(settings)
    try:
        if args.rebuild:
            kb.reset()
            print("Dropped the existing collection.")
        if not args.stats:
            n = ingest(kb, load_help_guides())
            print(f"Help guide: {n} chunks")
            if args.wikivoyage:
                loader = WikivoyageLoader(args.titles)
                print(f"Fetching {len(loader.titles)} Wikivoyage articles (CC BY-SA 4.0)...")
                n = ingest(kb, loader.lazy_load())
                print(f"Wikivoyage: {n} chunks" + (f"; not found/failed: {', '.join(loader.failed)}"
                                                   if loader.failed else ""))
        for source, count in sorted(kb.sources().items()):
            print(f"  {count:5d}  {source}")
        print(f"Total: {kb.count()} chunks")
    finally:
        kb.close()


def run_ask(args, settings: Settings) -> None:
    _require_rag()
    from travel_a2a.a2a import A2AClient, A2AServer, InProcessTransport
    from travel_a2a.agents import build_help_agent
    from travel_a2a.events import progress_listener

    agent = build_help_agent(settings)
    if agent is None:
        sys.exit("The help desk is switched off (A2A_RAG=0).")
    tracer = Tracer(enabled=not args.quiet, color=not args.no_color)
    client = A2AClient(InProcessTransport(A2AServer(agent)), tracer, caller="You")
    streamed: list[str] = []

    def on_progress(event: dict) -> None:   # print the answer as Sonnet writes it
        if event["type"] == "help_step":
            if streamed:
                print("\n[interrupted]")
                streamed.clear()
            if not args.quiet:
                print(f"... {event['step']}", flush=True)
        elif event["type"] == "help_token":
            streamed.append(event["text"])
            print(event["text"], end="", flush=True)

    token = progress_listener.set(on_progress)
    try:
        task = client.send_message(" ".join(args.question))
    finally:
        progress_listener.reset(token)
    answer = task.artifacts[-1].data if task.artifacts else {}
    if streamed:
        print()     # the answer is already on screen
    else:
        _say(f"Help Desk Agent ({answer.get('mode', '?')})", task.reply_text)
    for s in answer.get("sources", []):
        print(f"  [{s['n']}] {s['title']} > {s['section']}  ({s['url']}, {s['license']})")


def _run_and_leave(command) -> None:
    """For commands whose exit code matters. Temporal's library sometimes crashes while Python shuts
    down, after the work is done, and a repair that worked would look like a failed one."""
    import asyncio
    code = 0
    try:
        asyncio.run(command)
    except SystemExit as e:
        code = e.code if isinstance(e.code, int) else 1
        if isinstance(e.code, str):
            print(e.code, file=sys.stderr)
    sys.stdout.flush()
    sys.stderr.flush()
    os._exit(code)


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description="Distributed agent orchestration, with a travel example")
    p.add_argument("--mode", choices=["mock", "claude"], default="mock",
                   help="mock = offline rule-based brains, claude = Claude-powered agents")
    p.add_argument("--quiet", action="store_true", help="hide the A2A traffic trace")
    p.add_argument("--no-color", action="store_true")
    p.add_argument("--rag-llm", choices=["auto", "sonnet", "extractive"],
                   help="help desk answers: Sonnet (API key, costs credits) or extractive "
                        "(offline). auto = Sonnet only in --mode claude. Default: $A2A_RAG_LLM or auto")
    sub = p.add_subparsers(dest="command", required=True)

    for name in ("demo", "chat"):
        sp = sub.add_parser(name)
        sp.add_argument("--transport", choices=["inproc", "http"], default="inproc")
        sp.add_argument("--flight-port", type=int, default=8001)
        sp.add_argument("--hotel-port", type=int, default=8002)
        sp.add_argument("--help-port", type=int, default=8003)
        sp.add_argument("--flight-url", help="use an already-running Flight Agent")
        sp.add_argument("--hotel-url", help="use an already-running Hotel Agent")
        sp.add_argument("--help-url", help="use an already-running Help Desk Agent")

    sv = sub.add_parser("serve", help="run one specialist agent as an HTTP A2A server")
    sv.add_argument("agent", choices=["flight", "hotel", "help"])
    sv.add_argument("--host", default="127.0.0.1")
    sv.add_argument("--port", type=int, default=8001)

    # ---- RAG help desk (LangChain)
    ig = sub.add_parser("ingest", help="load the help guide (and Wikivoyage) into the vector store")
    ig.add_argument("--wikivoyage", action="store_true",
                    help="also fetch Wikivoyage articles (needs internet; CC BY-SA 4.0)")
    ig.add_argument("--titles", nargs="+", help="Wikivoyage article titles "
                    "(default: every city in the inventory + a few travel topics)")
    ig.add_argument("--rebuild", action="store_true", help="drop the collection first")
    ig.add_argument("--stats", action="store_true", help="only show what is stored")
    ak = sub.add_parser("ask", help="ask the Help Desk Agent one question (RAG over A2A)")
    ak.add_argument("question", nargs="+")

    # ---- optional Temporal engine (pip install temporalio)
    tw = sub.add_parser("temporal-worker", help="run the Temporal worker (TripWorkflow + activities)")
    tw.add_argument("--address", default=TEMPORAL)
    tw.add_argument("--flight-url", help="A2A Flight Agent URL (default: run in-process)")
    tw.add_argument("--hotel-url", help="A2A Hotel Agent URL (default: run in-process)")
    tw.add_argument("--help-url", help="A2A Help Desk Agent URL (default: run in-process)")
    tw.add_argument("--events-url", help="post live events here, e.g. http://127.0.0.1:8000/internal/events")
    tw.add_argument("--agents", default=os.environ.get("A2A_AGENTS_FILE", ""), metavar="FILE",
                    help="more A2A agents, for plans (docs/ANY_AGENTS.md)")
    pl = sub.add_parser("temporal-plan", help="run a plan with any A2A agents (docs/ANY_AGENTS.md)")
    pl.add_argument("plan", help="JSON file with the steps")
    pl.add_argument("--input", action="append", default=[], metavar="NAME=VALUE")
    pl.add_argument("--id", help="a name for this run; the same name can't run twice at the same time")
    pl.add_argument("--address", default=TEMPORAL)
    ps = sub.add_parser("temporal-plan-status", help="look at a plan, answer one of its steps, or cancel it")
    ps.add_argument("--id", required=True)
    ps.add_argument("--by", default="", metavar="NAME", help="your name, for the record")
    ps.add_argument("--step", help="the step that waits for you")
    said = ps.add_mutually_exclusive_group()
    said.add_argument("--text", default="")
    said.add_argument("--approve", action="store_true")
    said.add_argument("--reject", action="store_true")
    ps.add_argument("--cancel", action="store_true", help="stop, and undo what was done")
    ps.add_argument("--address", default=TEMPORAL)
    sub.add_parser("temporal-plan-demo", help="an order by three agents that have nothing to do with travel")
    tc = sub.add_parser("temporal-chat", help="chat through a durable TripWorkflow")
    tc.add_argument("--address", default=TEMPORAL)
    tc.add_argument("--trip-id", help="resume an existing trip workflow")
    tc.add_argument("--idle-timeout", type=int, default=1800, help="seconds before an idle trip expires")
    tc.add_argument("--orchestrator", choices=["rules", "claude"], default="rules")
    ta = sub.add_parser("temporal-approve", help="approve or reject a booking that is waiting for it")
    ta.add_argument("trip_id")
    ta.add_argument("--by", required=True, help="your name, for the record")
    ta.add_argument("--reject", action="store_true")
    ta.add_argument("--address", default=TEMPORAL)
    tr = sub.add_parser("temporal-reconcile",
                        help="compare all bookings with their trips now, and cancel leftovers")
    tr.add_argument("--report-only", action="store_true", help="don't cancel anything")
    tr.add_argument("--min-age", type=float, default=600, metavar="SECONDS",
                    help="skip younger bookings, which may belong to a running turn (default: 600)")
    tr.add_argument("--address", default=TEMPORAL)
    at = sub.add_parser("temporal-attention", help="list trips and bookings that need a person")
    at.add_argument("--address", default=TEMPORAL)
    ev = sub.add_parser("temporal-events", help="print the event log of a trip, with all repairs")
    ev.add_argument("--trip", required=True, metavar="ID", help="or: alerts (in the monitor), bookings")
    re_ = sub.add_parser("temporal-repair", help="deal with one of them (docs/RUNBOOK.md)")
    what = re_.add_mutually_exclusive_group(required=True)
    what.add_argument("--trip", metavar="ID")
    what.add_argument("--booking", metavar="CODE")
    action = re_.add_mutually_exclusive_group(required=True)
    for name, text in (("retry", "try to undo the trip now"),
                       ("close", "end the trip: a person has dealt with its bookings"),
                       ("stop", "end a stuck trip by force"),
                       ("cancel", "cancel a booking that no trip knows"),
                       ("keep", "let such a booking stand")):
        action.add_argument(f"--{name}", dest="action", action="store_const", const=name, help=text)
    re_.add_argument("--by", required=True, metavar="NAME", help="your name, for the record")
    re_.add_argument("--note", default="", help="what you did, or why")
    re_.add_argument("--address", default=TEMPORAL)
    mo = sub.add_parser("monitor", help="watch the system: metrics, alerts and one page (docs/MONITORING.md)")
    mo.add_argument("--address", default=TEMPORAL)
    mo.add_argument("--host", default="127.0.0.1")
    mo.add_argument("--port", type=int, default=8090)
    mo.add_argument("--backups", default="", metavar="FOLDER")
    mo.add_argument("--alertmanager", default="", metavar="URL")
    rp = sub.add_parser("temporal-replay",
                        help="before an upgrade: check that running trips survive the code installed here")
    rp.add_argument("--finished", type=int, default=50, metavar="N",
                    help="also check the latest N finished trips (default: 50)")
    rp.add_argument("--address", default=TEMPORAL)
    su = sub.add_parser("supplier", help="the made-up airline and hotel system for two regions (docs/REGIONS.md)")
    su.add_argument("--host", default="127.0.0.1")
    su.add_argument("--port", type=int, default=8010)
    su.add_argument("--data", default="supplier.db", metavar="FILE")
    sa = sub.add_parser("supplier-account", help="which region may book there, or change it")
    sa.add_argument("--region")
    sa.add_argument("--number", type=int, default=0)
    sa.add_argument("--port", type=int, default=8010)
    sub.add_parser("db-setup", help="create one database login per service (docs/FAILOVER.md); "
                                    "A2A_DATABASE_URL must be an administrator's")
    td = sub.add_parser("temporal-demo", help="scripted run on a throwaway local Temporal server")
    td.add_argument("--hotel-down", action="store_true",
                    help="simulate a Hotel Agent outage: the traveller waits, and the trip goes on by itself")
    td.add_argument("--idle-timeout", type=int, default=1800)
    td.add_argument("--orchestrator", choices=["rules", "claude"], default="rules")

    wb = sub.add_parser("web", help="web chat UI on a TripWorkflow (all-in-one by default)")
    wb.add_argument("--host", default="127.0.0.1", help="use 0.0.0.0 inside a container")
    wb.add_argument("--port", type=int, default=int(os.environ.get("PORT", "8000")),
                    help="default: $PORT (set by most hosts) or 8000")
    wb.add_argument("--address", help="existing Temporal server (default: start an embedded dev server)")
    wb.add_argument("--db-file", default=os.environ.get("TRIPS_DB_FILE") or None,
                    help="embedded server: keep workflow history in this SQLite file (default: $TRIPS_DB_FILE)")
    wb.add_argument("--temporal-bin", default=os.environ.get("TEMPORAL_CLI_PATH") or None,
                    help="embedded server: path to an installed `temporal` CLI (default: $TEMPORAL_CLI_PATH, else download)")
    wb.add_argument("--temporal-ui", action="store_true", help="embedded server: also start the Web UI on :8233")
    wb.add_argument("--no-worker", action="store_true", help="don't run a worker in this process")
    wb.add_argument("--orchestrator", choices=["rules", "claude"], default="rules")
    wb.add_argument("--allow-claude", action="store_true",
                    help="let users pick the Claude orchestrator (uses API credits)")
    wb.add_argument("--idle-timeout", type=int, default=1800)
    wb.add_argument("--flight-url")
    wb.add_argument("--hotel-url")
    wb.add_argument("--help-url")

    args = p.parse_args(argv)
    settings = Settings(mode=args.mode)
    if args.rag_llm:
        settings.rag_llm = args.rag_llm
    if args.command in ("demo", "chat"):
        settings.flight_port, settings.hotel_port = args.flight_port, args.hotel_port
        settings.help_port = args.help_port
    if args.command.startswith("temporal-") or args.command in ("web", "monitor"):
        run_temporal(args, settings)
        return
    if args.command in ("supplier", "supplier-account"):
        from travel_a2a import supplier_app
        (supplier_app.run_supplier if args.command == "supplier" else supplier_app.run_account)(args)
        return
    if args.command == "db-setup":
        from travel_a2a.storage import setup
        setup.run(settings.database_url)
        return
    {"demo": run_demo, "chat": run_chat, "serve": run_serve, "ingest": run_ingest,
     "ask": run_ask}[args.command](args, settings)


def run_temporal(args, settings: Settings) -> None:
    import asyncio
    try:
        from travel_a2a.temporal import cli
        if args.command == "web":
            from travel_a2a.web.server import run_web
    except ImportError as e:
        sys.exit(f"Missing optional dependency ({e.name}). Install: pip install temporalio fastapi uvicorn")
    tracer = Tracer(enabled=not args.quiet, color=not args.no_color)
    try:
        if args.command == "temporal-worker":
            asyncio.run(cli.run_worker(args, settings, tracer))
        elif args.command == "temporal-chat":
            asyncio.run(cli.run_chat(args, settings))
        elif args.command == "temporal-approve":
            asyncio.run(cli.run_approve(args))
        elif args.command == "temporal-reconcile":
            _run_and_leave(cli.run_reconcile(args, settings))
        elif args.command == "temporal-attention":
            _run_and_leave(cli.run_attention(args))
        elif args.command == "temporal-events":
            cli.run_events(args, settings)
        elif args.command == "temporal-repair":
            _run_and_leave(cli.run_repair(args, settings))
        elif args.command == "monitor":
            from travel_a2a.monitor import run_monitor
            asyncio.run(run_monitor(args, settings))
        elif args.command in ("temporal-plan", "temporal-plan-status"):
            from travel_a2a.temporal.plan_cli import run_plan
            _run_and_leave(run_plan(args))
        elif args.command == "temporal-plan-demo":
            from travel_a2a.temporal.plan_cli import run_plan_demo
            asyncio.run(run_plan_demo(settings))
        elif args.command == "temporal-replay":
            asyncio.run(cli.run_replay(args))
        elif args.command == "web":
            asyncio.run(run_web(args, settings, tracer))
        else:
            asyncio.run(cli.run_demo(args, settings, tracer))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
