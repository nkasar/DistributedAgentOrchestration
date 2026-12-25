# Temporal engine

The in-memory engine keeps every trip in a Python dict: a restart loses the
conversation, a failed hotel leaves an orphaned flight, and nothing happens
when a traveller walks away. The optional **Temporal engine** runs the same
orchestration rules inside a durable workflow.

## What Temporal adds

| Problem in the in-memory engine | Temporal feature used |
|---|---|
| Trip state lost on restart | Workflow state rebuilt from event history (replay) |
| Multi-turn waits on a human (minutes to days) | Workflow **Updates** (`chat`, `cancel_trip`) + `wait_condition` |
| Flaky network to specialist agents | **Activities** with timeouts and retry policy |
| Worker dies during a call | **Heartbeats**: another worker takes over after about 15 seconds |
| Flight booked, hotel fails | **Saga compensation**: `undo` activity, retried for up to 24 hours |
| Reply lost after a booking | `settle_message` activity: find out before going on ([SAGAS.md](SAGAS.md)) |
| Abandoned conversations | **Durable timer**: idle trips expire and roll back |
| "Where is my trip?" | Workflow **Query** `status()` |

## Design

```mermaid
flowchart LR
    CLI["temporal-chat<br/>(client)"] -- "Update chat(text) → reply" --> WF
    CLI -- "Query status()" --> WF
    subgraph Worker
        WF["TripWorkflow<br/>(deterministic: trip_logic.mock_turn)"]
        ACT["TravelActivities<br/>send_to_agent · settle_message · undo · cancel_remote_task"]
    end
    WF -- "execute_activity" --> ACT
    ACT -- "A2A SendMessage (JSON-RPC)" --> F[Flight Agent]
    ACT -- "A2A SendMessage (JSON-RPC)" --> H[Hotel Agent]
    TS[(Temporal server<br/>event history)] --- WF
```

* **One workflow per trip**: workflow id = trip id. `temporal-chat --trip-id`
  reattaches to it from any machine, at any time.
* **Shared rules**: `travel_a2a/agents/trip_logic.py` contains the
  orchestration rules with no I/O, clock or randomness. The in-memory
  `TravelAgent` and the `TripWorkflow` both call `mock_turn(trip, text, call)`;
  only `call` differs (direct A2A call vs. activity).
* **Turns are serialised** with an `asyncio.Lock` inside the workflow, so two
  updates never interleave.
* **Exactly-once turns over at-least-once activities**: the workflow creates a
  deterministic `message_id` (`workflow.uuid4()`) for every A2A message. The A2A
  server remembers message IDs and returns the original task for a duplicate,
  so a retried activity never repeats a turn or double-books.
* **Errors**
  * Network/server errors → retried after about 1 s, 2 s, 4 s … (6 attempts, 45 s in all). An
    agent that keeps failing is not called for a while: see [OUTAGES.md](OUTAGES.md).
  * `RemoteTaskLost` (specialist restarted and forgot the task) → not retried;
    the workflow reopens the request as a new task in the same context and
    re-sends known facts.
  * Retries exhausted → it is unknown whether the step worked. The workflow finds out
    before anything new is sent; if the hotel agent is down after the flight was
    booked, the traveller chooses: wait, keep only the flight, or cancel. See
    [SAGAS.md](SAGAS.md) and [OUTAGES.md](OUTAGES.md#what-the-traveller-gets).
* **Expiry**: no update for `idle_timeout_seconds` (default 30 min) → open remote
  tasks are cancelled; for an all-or-nothing trip a lone flight is cancelled;
  outcome `expired`.

### Workflow outcomes

| Outcome | When |
|---|---|
| `completed` | Everything requested is booked (or the hotel was declined) |
| `compensated` | Hotel failed after the flight → flight cancelled |
| `compensating` | Not final: the rollback continues in the background |
| `needs_attention` | Not final: something could not be undone within 24 hours, and the trip waits for a person |
| `closed` | A person dealt with it by hand (`temporal-repair --close`) |
| `canceled` | Traveller sent `/cancel` (`cancel_trip` update) |
| `expired` | Idle timer fired, the trip reached its time limit, or nobody decided on a booking |

## Running it

```powershell
pip install temporalio
```

**Self-contained demo** (starts a throwaway local Temporal server; the first run
downloads the Temporal CLI):

```powershell
python main.py temporal-demo
```
```powershell
python main.py temporal-demo --hotel-down
```

`--hotel-down` points the hotel activity at a dead address: watch Temporal retry
(~15 s), then the traveller is asked what to do and waits. When the Hotel Agent is back, the
trip goes on by itself and finishes `completed`.

**Real setup**: four terminals, each command on its own:

```powershell
temporal server start-dev
```
```powershell
python main.py serve flight --port 8001
```
```powershell
python main.py serve hotel --port 8002
```
```powershell
python main.py temporal-worker --flight-url http://127.0.0.1:8001 --hotel-url http://127.0.0.1:8002
```

Then chat (in a fifth terminal):

```powershell
python main.py temporal-chat
```

Try the durability story: answer a couple of questions, stop the **worker**
(Ctrl+C), start it again, and keep chatting; or `quit` the chat and come back
with `python main.py temporal-chat --trip-id <id>`. The Temporal Web UI from
`start-dev` (http://localhost:8233) shows each turn as an Update and each A2A call
as an Activity.

Without `--flight-url/--hotel-url` the worker runs the specialists in-process,
which is convenient, but their task state dies with the worker. After a restart the
workflow reopens the remote request (see `RemoteTaskLost` above).

## Parallel hotel search (optional)

With `A2A_PARALLEL_SEARCH=1`, a new trip searches hotels while the flight search runs. The
hotel options are then ready when the flight is booked. Bookings stay in order: flight first.

* It starts only when the traveller has already given the destination, date, nights and
  number of people. Otherwise the trip runs as usual.
* The search is a background activity. The flight options never wait for it, and it gives up
  after two tries, because the normal search still follows.
* Check-in is a guess: the departure day. After the flight is booked, the Hotel Agent gets the
  real facts and searches again if any of them changed.
* If the trip is canceled or expires, the unused hotel request is closed.

### Is it worth it?

Measured with `python -m evals.parallel_search`: the time a traveller waits in a whole trip,
where only the supplier's delay is simulated.

| Each supplier search takes | Nights known at the start | Nights asked later |
|---|---|---|
| 0 s (the built-in inventory) | No real difference | No real difference |
| 1 s | 2.4 s → 1.4 s | 2.6 s → 2.6 s |
| 3 s | 6.4 s → 3.6 s | 6.5 s → 6.6 s |

It saves one hotel search, and only for travellers who say everything up front. **It is off by
default**, because the built-in inventory answers at once. Switch it on when real suppliers
take a second or more. Consider the costs first: trips that are abandoned after the flight
search have made a hotel search for nothing, and with Claude-powered specialists that also
costs tokens. Real hotel prices can also change while the traveller chooses a flight.

It applies to the rule-based orchestrator. Claude decides its own steps, and is told to handle
the flight first. Whether it would search in parallel well can only be measured with real API
calls.

To try it with slow suppliers in the [distributed setup](DISTRIBUTED.md):

```powershell
$env:A2A_PARALLEL_SEARCH = "1"; $env:A2A_SUPPLIER_DELAY_SECONDS = "2"
```
```powershell
docker compose -f deploy/distributed/docker-compose.yml up -d --wait
```

## Claude orchestrator inside the workflow

Start a trip with `orchestrator="claude"` (`temporal-chat --orchestrator claude`,
or pick it in the web UI when the server runs with `--allow-claude`). Then:

* Each Claude call is the **`llm_turn` activity**. The workflow sends the transcript;
  the activity builds the system prompt (from the specialists' Agent Cards) and the
  `send_to_agent` tool, calls Claude, and returns the content blocks as plain
  dicts. Thinking blocks are kept unchanged, so they stay valid when sent back.
* When Claude asks for `send_to_agent`, the **workflow** runs it as a
  `send_to_agent` activity. The A2A traffic, retries and rollback are the same as
  in rules mode. Starting a hotel task marks the trip as wanting a hotel, so a
  hotel failure is handled in the same way too.
* The transcript is workflow state. After a crash it is rebuilt by replay, and no
  Claude call is repeated: completed activity results come from history.
* A bad request to Claude (4xx) is not retried. Rate limits, overload and network
  errors are retried by Temporal. If Claude stays unreachable, the rule-based orchestrator
  takes over ([OUTAGES.md](OUTAGES.md#what-the-traveller-gets)).
* With the Claude orchestrator, a trip is `completed` once both a flight and a
  hotel are booked. If the traveller only wants a flight, the trip stays open until
  the idle timer ends it, and the flight is kept.

### Continue-as-new

Every turn adds events to the workflow history, and with Claude each turn also
carries the transcript. After `max_turns_per_run` turns (default 25), or when
Temporal suggests it, the workflow **continues as new**. It starts a fresh run
whose input is a snapshot: the trip state, turn count, notes and transcript.
Clients use a handle without a run id, so their updates and queries follow the
latest run automatically. `status()` shows `run_id` and `runs_continued`.

## Web chat UI

```powershell
pip install temporalio fastapi uvicorn
```
```powershell
python main.py web
```

This opens http://127.0.0.1:8000. In one process it runs the following:

* a Temporal dev server (embedded; `--db-file trips.db` keeps history on disk,
  `--temporal-ui` also serves the Temporal Web UI on :8233);
* the worker, with the Flight and Hotel agents in-process;
* the FastAPI app and the single-page chat UI.

```
browser --POST /api/trips/{id}/messages--> FastAPI --Update chat(text)--> TripWorkflow
browser <--SSE /api/trips/{id}/events---- EventHub <--emit-- activities
```

* The POST returns the final reply (the Update result). The **SSE stream** shows
  what happens *during* the turn. It carries every A2A request and response
  between the agents (with data hand-offs and booking artifacts), plus Claude's
  reply text as it streams (`llm_delta` events, batched to about 10 per second) and the
  Help Desk's steps and answer text ([RAG.md](RAG.md#streaming)).
* **Reload or share the URL** (`#trip=<id>`): the page asks the workflow for its
  status and re-renders the conversation from the server's event backlog.
* To use separate processes, run `web --address localhost:7233 --no-worker` plus a
  `temporal-worker --events-url http://127.0.0.1:8000/internal/events`. The worker
  then posts its events to the web server.
* The Claude orchestrator is off unless you pass `--allow-claude` or
  `--orchestrator claude`, because it uses API credits.

| Endpoint | Purpose |
|---|---|
| `POST /api/trips` | start a `TripWorkflow` (`{"orchestrator": "rules" \| "claude"}`) |
| `POST /api/trips/{id}/messages` | `chat` Update, returns `{reply, status}` |
| `POST /api/trips/{id}/decision` | `decide` Update: approve or reject a waiting booking ([CONTROLS.md](CONTROLS.md)) |
| `POST /api/trips/{id}/cancel` | `cancel_trip` Update |
| `GET /api/trips/{id}` | `status` Query |
| `GET /api/trips/{id}/transcript` | the trip's events, from the event log or this server's memory (for reloads) |
| `GET /api/trips/{id}/events` | SSE stream of live events |
| `POST /internal/events/{id}` | event ingest from an external worker |

## Limits and next steps

* The specialists' own state is in memory unless `A2A_DATABASE_URL` is set; see
  [DURABLE_AGENTS.md](DURABLE_AGENTS.md).
* Without `A2A_DATABASE_URL`, the web UI's events are in the web server's memory, and a
  reloaded page shows only the trip status after a restart. With it they are in the event
  log ([CONTROLS.md](CONTROLS.md#event-log)).
* Set `A2A_EVENTS_TOKEN` to protect `/internal/events`.
* The time-skipping test server does not support Updates, so the tests use the
  local dev server with short real timeouts.
