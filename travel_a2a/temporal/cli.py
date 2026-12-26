"""Command-line entry points for the Temporal engine (wired up in main.py)."""
from __future__ import annotations

import asyncio
import json
import time
import uuid

from temporalio.client import Client, WorkflowFailureError, WorkflowUpdateFailedError
from temporalio.common import WorkflowIDConflictPolicy
from temporalio.service import RPCError, RPCStatusCode

from ..config import Settings
from ..stopping import on_stop
from .worker import build_remotes, make_worker
from .workflow import TASK_QUEUE, TripParams, TripResult, TripWorkflow

DEMO_SCRIPT = [
    "Hi! I need to fly from New York to Paris on December 15 for 2 people, "
    "and I'll need a hotel there too.",
    "The cheapest one, please.",
    "Ada Lovelace",
    "4 nights",
    "Option 2",
]
UNREACHABLE = "http://127.0.0.1:9"   # nothing listens here: simulates a hotel agent outage


def _print_result(result: TripResult) -> None:
    print(f"\n=== Workflow finished: outcome={result.outcome} ===")
    print(result.summary)
    for k, b in result.canceled.items():
        print(f"  (canceled {k} booking {b.get('confirmation')})")
    for n in result.notes:
        print(f"  note: {n}")


async def say(handle, text: str, message_id: str) -> str:
    """Send one chat message. Sending it again with the same id returns the first reply, also
    when the trip has ended since."""
    pauses = [0.5, 1.0]
    while True:
        try:
            return await handle.execute_update(TripWorkflow.chat, text, id=message_id)
        except RPCError as e:
            if e.status != RPCStatusCode.NOT_FOUND:
                raise
            try:        # the trip is over, perhaps because of this very message
                return await handle.get_update_handle_for(TripWorkflow.chat, message_id).result()
            except RPCError:
                # Or a Temporal server was restarted and has forgotten the message, although it had
                # accepted it. Sending it again is safe: the id makes it count once.
                if not pauses:
                    raise e from None
        await asyncio.sleep(pauses.pop(0))


async def start_trip(client: Client, trip_id: str, idle_timeout: int,
                     task_queue: str = TASK_QUEUE, orchestrator: str = "rules",
                     max_turns_per_run: int = 25, settings: Settings | None = None):
    """Start the trip workflow (or attach to a running one) and return a handle.

    The handle has no run id, so updates and queries always reach the *latest*
    run, also after the workflow continued-as-new. ``settings`` supplies the trip's limits
    and whether to search hotels in parallel."""
    limits = {} if settings is None else dict(
        max_tokens=settings.max_trip_tokens, max_cost_usd=settings.max_trip_cost_usd,
        max_trip_seconds=settings.max_trip_seconds,
        approval_timeout_seconds=settings.approval_timeout_seconds,
        parallel_search=settings.parallel_search, call_timeout_seconds=settings.call_seconds,
        hold_seconds=settings.hold_seconds, rollback_timeout_seconds=settings.rollback_seconds)
    await client.start_workflow(
        TripWorkflow.run,
        TripParams(idle_timeout_seconds=idle_timeout, orchestrator=orchestrator,
                   max_turns_per_run=max_turns_per_run, **limits),
        id=trip_id, task_queue=task_queue,
        id_conflict_policy=WorkflowIDConflictPolicy.USE_EXISTING)
    return client.get_workflow_handle_for(TripWorkflow.run, trip_id)


# ----------------------------------------------------------------- worker
async def schedule_reconciliation(client: Client, settings: Settings) -> None:
    if not settings.database_url or settings.reconcile_minutes <= 0:
        return
    from .reconcile import ensure_schedule
    try:
        await ensure_schedule(client, settings.reconcile_minutes, settings.reconcile_fix)
    except RPCError as e:       # two workers starting together: the other one has done it
        print(f"The bookings check could not be scheduled: {e.message}")


async def run_worker(args, settings: Settings, tracer) -> None:
    from .. import metrics, telemetry
    from ..eventlog import with_log
    from ..events import EventTracer, HttpEventSink, NullSink
    telemetry.setup("worker")
    metrics.serve(settings.metrics_port)
    client = await Client.connect(args.address)
    sink = with_log(HttpEventSink(args.events_url, settings.events_token) if args.events_url
                    else NullSink(), settings.database_url)
    remotes = build_remotes(settings, args.flight_url, args.hotel_url, EventTracer(sink, tracer),
                            help_url=args.help_url)
    if args.agents:
        from .plan_cli import load_agents
        remotes.update(load_agents(args.agents, EventTracer(sink, tracer)))
    where = "remote A2A servers" if args.flight_url else "in-process specialists"
    print(f"Temporal worker on task queue '{TASK_QUEUE}' at {args.address}, using {where}. Ctrl+C to stop.")
    worker = make_worker(client, remotes, settings=settings, sink=sink)
    await schedule_reconciliation(client, settings)
    stop, loop = asyncio.Event(), asyncio.get_running_loop()
    on_stop(lambda: loop.call_soon_threadsafe(stop.set))
    await worker.run(stop)
    print("Stopped; nothing was left unfinished.")


async def run_attention(args) -> None:
    """List what needs a person, with the command that deals with it."""
    from .attention import look
    found = await look(await Client.connect(args.address))
    print(f"{found.open_trips} trips in progress.")
    for t in found.trips:
        state = "HAS GIVEN UP" if t.needs == "person" else "is still trying"
        print(f"\nTrip {t.id} {state} after {t.seconds / 60:.0f} minutes:")
        for what in t.what:
            print(f"  {what}")
        print(f"  -> temporal-repair --trip {t.id} --retry --by YOU")
        print(f"  -> temporal-repair --trip {t.id} --close --by YOU --note \"what you did\"")
    for trip in found.stuck:
        print(f"\nTrip {trip} IS STUCK: its workflow code keeps failing.")
        print(f"  -> temporal-repair --trip {trip} --stop --by YOU --note \"why\"   (last resort)")
    for line in found.leftovers:
        print(f"\nBooking without a trip: {line}")
    if found.leftovers:
        print("  -> temporal-repair --booking CODE --cancel --by YOU")
        print("  -> temporal-repair --booking CODE --keep --by YOU --note \"why it may stay\"")
    if not (found.trips or found.stuck or found.leftovers):
        print("Nothing needs a person.")


def run_events(args, settings: Settings) -> None:
    """Print what happened, oldest first."""
    if not settings.database_url:
        raise SystemExit("The event log needs a database (A2A_DATABASE_URL).")
    from ..eventlog import EventLog
    for event in EventLog(settings.database_url).history(args.trip):
        what = {k: v for k, v in event.items() if k not in ("id", "type", "ts") and v not in ("", [], None)}
        when = time.strftime("%Y-%m-%d %H:%M:%SZ", time.gmtime(event.get("ts", 0)))
        print(f"{when} {event['type']}: " + ", ".join(f"{k}: {v}" for k, v in what.items()))


async def run_repair(args, settings: Settings) -> None:
    """Do what a person has decided. Every repair is recorded with their name first."""
    from .reconcile import ReconcileParams, ReconcileWorkflow, StaffAction, StaffWorkflow
    from .workflow import Repair
    client = await Client.connect(args.address)
    try:
        if args.trip and args.action in ("retry", "close"):
            handle = client.get_workflow_handle_for(TripWorkflow.run, args.trip)
            print(await handle.execute_update(TripWorkflow.repair, Repair(args.action, args.by, args.note)))
            return
        if bool(args.trip) != (args.action == "stop"):
            raise SystemExit("--retry, --close and --stop go with --trip; --cancel and --keep with --booking.")
        print(await client.execute_workflow(
            StaffWorkflow.run, StaffAction(args.action, args.trip or args.booking, args.by, args.note),
            id=f"staff-{uuid.uuid4().hex[:8]}", task_queue=TASK_QUEUE))
        if args.booking:        # so that the alert ends now and not after the next hourly check
            report = await client.execute_workflow(
                ReconcileWorkflow.run, ReconcileParams(fix=settings.reconcile_fix),
                id=f"reconcile-{uuid.uuid4().hex[:8]}", task_queue=TASK_QUEUE)
            print(f"Checked again: {len(report.attention)} left for a person.")
    except (WorkflowUpdateFailedError, WorkflowFailureError) as e:
        cause: BaseException = e
        while cause.__cause__:
            cause = cause.__cause__
        raise SystemExit(f"Not done: {cause}") from None
    except RPCError as e:
        if e.status != RPCStatusCode.NOT_FOUND:
            raise SystemExit(f"Not done: {e.message}") from None
        try:
            outcome = (await client.get_workflow_handle_for(TripWorkflow.run, args.trip).result()).outcome
        except RPCError:
            raise SystemExit(f"Not done: there is no trip {args.trip}.") from None
        except WorkflowFailureError:
            outcome = "stopped"
        print(f"Nothing to do any more: the trip has ended as {outcome}.")


async def run_replay(args) -> None:
    """Check that the running trips survive an upgrade to the code installed here."""
    from .upgrade import replay_trips
    report = await replay_trips(await Client.connect(args.address), args.finished)
    print(f"Replayed {report.checked} trips; {len(report.broken)} would get stuck.")
    for trip_id, problem in report.broken.items():
        print(f"  {trip_id}: {problem}")
    if report.broken:
        raise SystemExit("Don't upgrade: guard the change with workflow.patched (docs/FAILOVER.md).")


async def run_reconcile(args, settings: Settings) -> None:
    """Run the bookings check now; a worker with a database does the work."""
    from .reconcile import ReconcileParams, ReconcileWorkflow
    if not settings.database_url:
        raise SystemExit("The bookings check needs A2A_DATABASE_URL, here and for the worker.")
    client = await Client.connect(args.address)
    report = await client.execute_workflow(
        ReconcileWorkflow.run, ReconcileParams(fix=not args.report_only, min_age_seconds=args.min_age),
        id=f"reconcile-{uuid.uuid4().hex[:8]}", task_queue=TASK_QUEUE)
    print(f"Checked {report.checked} bookings.")
    for title, lines in (("Canceled", report.canceled), ("Needs a person", report.attention)):
        for line in lines:
            print(f"  {title}: {line}")


# ------------------------------------------------------------------- chat
async def run_approve(args) -> None:
    """Decide on a waiting booking. Whoever can reach Temporal can do this, so ``--by`` is
    taken on trust; the web API authenticates approvers instead."""
    from .workflow import Decision
    client = await Client.connect(args.address)
    handle = client.get_workflow_handle_for(TripWorkflow.run, args.trip_id)
    pending = (await handle.query(TripWorkflow.status))["pending_approval"]
    if not pending:
        print("Nothing is waiting for approval in this trip.")
        return
    print(f"{'Rejecting' if args.reject else 'Approving'}: {pending['description']}")
    print(await handle.execute_update(
        TripWorkflow.decide, Decision(pending["request_id"], not args.reject, args.by)))


async def run_chat(args, settings: Settings) -> None:
    client = await Client.connect(args.address)
    trip_id = args.trip_id or f"trip-{uuid.uuid4().hex[:8]}"
    handle = await start_trip(client, trip_id, args.idle_timeout, orchestrator=args.orchestrator,
                              settings=settings)
    print(f"Trip workflow id: {trip_id}")
    print(f"Leave any time with 'quit' and come back with:  python main.py temporal-chat --trip-id {trip_id}")
    print("Commands: /status  /cancel  quit")
    status = await handle.query(TripWorkflow.status)
    if status["turns"]:
        print(f"(Resuming: {status['turns']} turn(s) so far, phase '{status['phase']}')")
    while True:
        text = (await asyncio.to_thread(input, "\nYou: ")).strip()
        if text.lower() in ("quit", "exit", "q"):
            print(f"The trip keeps waiting for you in Temporal (id {trip_id}).")
            return
        if not text:
            continue
        try:
            if text == "/status":
                print(json.dumps(await handle.query(TripWorkflow.status), indent=2))
                continue
            if text == "/cancel":
                reply = await handle.execute_update(TripWorkflow.cancel_trip)
            else:
                reply = await say(handle, text, uuid.uuid4().hex)
        except (WorkflowUpdateFailedError, RPCError) as e:
            print(f"\n(The trip workflow did not accept that: {e})")
            break
        print(f"\nTravel Agent: {reply}")
        status = await handle.query(TripWorkflow.status)
        if status["outcome"] != "open":
            break
    if (await handle.query(TripWorkflow.status))["outcome"] == "compensating":
        print("\n(Waiting until everything is undone. You can leave with Ctrl+C: it goes on without you.)")
    try:
        _print_result(await handle.result())
    except WorkflowFailureError as e:
        print(f"Workflow failed: {e}")


# ------------------------------------------------------------------- demo
class _Notices:
    """An event sink that keeps what the trip says by itself."""

    def __init__(self) -> None:
        self.queue: asyncio.Queue[str] = asyncio.Queue()
        self._loop = asyncio.get_running_loop()

    def emit(self, trip_id: str, event: dict) -> None:
        if event["type"] == "notice":
            self._loop.call_soon_threadsafe(self.queue.put_nowait, event["text"])


async def run_demo(args, settings: Settings, tracer) -> None:
    from temporalio.testing import WorkflowEnvironment

    print("Starting a local Temporal dev server (first run downloads the Temporal CLI)...")
    async with await WorkflowEnvironment.start_local() as env:
        hotel_url = UNREACHABLE if args.hotel_down else None
        remotes = build_remotes(settings, tracer=tracer)
        if args.hotel_down:
            from ..a2a import A2AClient, HttpTransport
            from ..agents import build_hotel_agent
            working = remotes["hotel"]
            down = A2AClient(HttpTransport(hotel_url, timeout=2), tracer, caller="TripWorkflow")
            down._card = build_hotel_agent(settings).card  # skip discovery of the dead server
            remotes["hotel"] = down
            print("The Hotel Agent is DOWN at first: watch Temporal retry the hotel call (about 15 "
                  "seconds). The traveller then waits, and the Hotel Agent comes back.")
        notices = _Notices()
        async with make_worker(env.client, remotes, settings=settings, sink=notices):
            handle = await start_trip(env.client, f"demo-{uuid.uuid4().hex[:6]}", args.idle_timeout,
                                      orchestrator=args.orchestrator)
            print(f"Trip workflow id: {handle.id}")
            for turn in DEMO_SCRIPT:
                print(f"\nYou: {turn}")
                print(f"\nTravel Agent: {await handle.execute_update(TripWorkflow.chat, turn)}")
                if (await handle.query(TripWorkflow.status))["outcome"] != "open":
                    break
                if (await handle.query(TripWorkflow.status))["hold"]:
                    print("\nYou: 1")
                    print(f"\nTravel Agent: {await handle.execute_update(TripWorkflow.chat, '1')}")
                    print("\n(The Hotel Agent is back. Nobody writes anything now.)")
                    down.transport = working.transport
                    print(f"\nTravel Agent: {await asyncio.wait_for(notices.queue.get(), 120)}")
            print("\nQuery status():", json.dumps(await handle.query(TripWorkflow.status), indent=2))
            _print_result(await handle.result())
