# Distributed Agent Orchestration

Run work across many AI agents, and leave nothing half done when one of them fails. Agents talk to each
other over the [A2A protocol](https://a2a-protocol.org/latest/specification/), so any A2A agent can take
part. [Temporal](https://temporal.io) keeps the work going when processes die, and Postgres holds the state.

The hard part is not the conversation. Independent agents have no common transaction: one charges the
customer, the next one fails, and a reply gets lost in between. The system promises:

> When the work has ended, everything that an agent did is listed in the result, or undone, or a person has
> been told about it.

There are two ways to use it:

* **[Your own agents](docs/ANY_AGENTS.md):** describe the steps in a JSON plan. The order, the data between
  agents, retries, approvals and rollback are taken care of. The example is an order handled by a
  warehouse, a payment and a shipping agent.
* **The travel example:** a complete system around a conversation, in which a Travel Agent delegates to a Flight
  Agent, a Hotel Agent and a Help Desk. It is what the failure tests below run.

```mermaid
flowchart LR
    U[User] --> G[Gateway] --> W[Web ×2]
    W --> T[Temporal ×2]
    T --> K[Workers ×2<br/>orchestration]
    K -- A2A --> F[Flight Agent ×2]
    K -- A2A --> H[Hotel Agent ×2]
    K -- A2A --> D[Help Desk ×2<br/>RAG]
    K -- A2A --> X[Your agents]
    F & H & D --> P[(Postgres<br/>leader + follower)]
    T -- trip history --> P
    P -. live copy .-> R[(Second region)]
    M[Prometheus, alerts,<br/>traces] -. watch .-> W & K
```

## What it survives

Measured with the travel example in containers on one computer, while simulated travellers kept
booking. In these tests nobody got a booking twice.

| What happens | Result | More |
|---|---|---|
| All 18 containers are restarted, one after the other | No traveller sees an error; slowest answer 7 to 17 s | [Failover](docs/FAILOVER.md#measured) |
| The leading database is killed | The follower takes over; slowest answer 11 to 16 s | [Failover](docs/FAILOVER.md#measured) |
| An agent books, but its reply is lost | The trip finds out what happened before it books anything new | [Sagas](docs/SAGAS.md) |
| The hotel can't be booked | The traveller decides: wait, keep the flight, or cancel everything | [Outages](docs/OUTAGES.md) |
| A whole region is killed | The second one books again within 40 s of one command; less than 3 s of data lost | [Regions](docs/REGIONS.md#measured) |
| Only the connection between the regions is cut | The old region is locked out, and bookings missing from the copy come back from the supplier | [Regions](docs/REGIONS.md#conflicts) |

## Design decisions

* **Temporal runs the work, code decides the state.** A model can suggest an action, but whether it
  was done, canceled or undone is never up to the model.
* **"Unknown" is not "failed".** After a lost reply, the agent is asked what it did, under the same
  message ID. Trying again blindly is how customers get charged twice. An agent that
  can't tell is never sent the same thing twice; a person is told instead.
* **Failures stay small.** Each agent has its own circuit breaker and its own queue, so a hanging
  hotel agent holds up only the work that needs it.
* **One region works at a time.** Two active regions could book the same trip twice, and a booking can't be
  merged. A person starts a takeover, because "the other region is dead" and "the connection is cut" look the same.
* **Limits and approvals are enforced in code:** tokens, cost and time per trip, and a person's approval
  for expensive bookings ([Controls](docs/CONTROLS.md)).

## Run it with any agents

This needs Python 3.10+ and no API key. Three agents handle two orders, one of which is rolled back:

```powershell
git clone https://github.com/nkasar/DistributedAgentOrchestration; cd DistributedAgentOrchestration
```
```powershell
pip install temporalio
```
```powershell
python main.py --quiet temporal-plan-demo
```

[Use your own agents](docs/ANY_AGENTS.md) shows how to connect yours.

## Run the travel example

You need Docker with about 1.5 GB of free memory. No API key is needed: the agents follow rules by default.

```powershell
docker compose -f deploy/distributed/docker-compose.yml up -d --build --wait
```

Open http://localhost:8000 and book a trip, for example
`Fly from London to Tokyo on March 3 for 1 person, and I need a hotel`. Then kill something in the
middle of it, and go on chatting:

```powershell
docker kill travel-distributed-worker-1
```

http://localhost:8233 shows the trip in Temporal, http://localhost:16686 the traces, and
http://localhost:8090 the alerts.

## What is simulated

* Plans with any agents are tested with injected faults, not yet in the container tests above.
* The airlines, hotels, prices and suppliers are made up.
* Both regions run on one computer. That shows the logic, not the distance.
* With Claude, the agents are tested only against scripted replies, not yet against the real API.

## Find your way

| Topic | Guide |
|---|---|
| Your own agents | [ANY_AGENTS](docs/ANY_AGENTS.md) |
| Architecture and protocol | [ARCHITECTURE](docs/ARCHITECTURE.md), [SYSTEM_DESIGN](docs/SYSTEM_DESIGN.md) |
| Durable trips, rollback, outages | [TEMPORAL](docs/TEMPORAL.md), [SAGAS](docs/SAGAS.md), [OUTAGES](docs/OUTAGES.md) |
| Containers, failover, regions | [DISTRIBUTED](docs/DISTRIBUTED.md), [FAILOVER](docs/FAILOVER.md), [REGIONS](docs/REGIONS.md) |
| Operation | [MONITORING](docs/MONITORING.md), [RUNBOOK](docs/RUNBOOK.md), [CONTROLS](docs/CONTROLS.md) |
| Help desk (RAG) and evals | [RAG](docs/RAG.md), [HOW_RAG_WORKS](docs/HOW_RAG_WORKS.md), [EVALS](docs/EVALS.md) |
| Background | [17 ways to build LLM applications](docs/AI_ARCHITECTURE_PATTERNS.md), and where this project uses each one |

---

## The travel agents without containers

The travel agents also run in one Python process. The default offline mode needs only Python 3.10+, no
packages. The A2A layer is written from scratch (`travel_a2a/a2a/`), so you can read the protocol.
Streaming and push notifications are not implemented.

```powershell
python main.py demo
```

The demo runs a scripted 5-turn conversation and prints every A2A message
between the agents (`-->` requests, `<--` task responses, artifacts).

Chat yourself:

```powershell
python main.py chat
```

Try: `I want to fly from London to Tokyo on March 3 for 1 person and need a hotel near the airport`.
Then answer the follow-up questions, for example `cheapest`, `Grace Hopper`, `3 nights`, `option 2`.

Requests and preferences are remembered across turns. The hotel request in the first
message (including "near the airport") is acted on once the flight is booked, without
asking again. Hotels can be limited to one area: `Near Airport`, `City Centre`,
`Old Town`, `Business District` or `Waterfront`.

## Transports

| Command | What happens |
|---|---|
| `python main.py chat` | Specialists run in-process; payloads still round-trip through JSON |
| `python main.py chat --transport http` | Specialists are served on `127.0.0.1:8001/8002` and called over HTTP |
| Separate processes (below) | Each agent is its own server, discovered by its Agent Card |

```powershell
python main.py serve flight --port 8001
```
```powershell
python main.py serve hotel --port 8002
```
```powershell
python main.py chat --flight-url http://127.0.0.1:8001 --hotel-url http://127.0.0.1:8002
```

Agent card: `http://127.0.0.1:8001/.well-known/agent-card.json`.

## Claude mode

The same agents can use Claude (`claude-opus-5-5`) with tool use instead of the
rule-based brains:

```powershell
pip install anthropic
```
```powershell
$env:ANTHROPIC_API_KEY = "<your key>"; python main.py --mode claude chat
```

* Flight and Hotel agents get domain tools (`search_flights`, `book_flight`,
  `search_hotels`, `book_hotel`) in a manual agentic loop. History is kept per A2A `contextId`.
* The Travel Agent gets one tool, `send_to_agent(agent, message, data)`, and
  sees the specialists' Agent Cards in its system prompt.
* Multi-turn: both levels keep the whole conversation. The Travel Agent handles a message
  with several requests one at a time and passes earlier preferences on (for example
  `area: "Near Airport"` to the Hotel Agent). The Hotel Agent's `search_hotels` tool takes
  that area and keeps using it in later searches.
* Server-side refusal fallbacks are on by default (`A2A_FALLBACKS=0` turns them off).
  `A2A_MODEL` and `A2A_EFFORT` (default `medium`) override the model and effort.
* Task state (`TASK_STATE_COMPLETED` or `TASK_STATE_INPUT_REQUIRED`) is still decided by code: a task
  is completed when a booking tool succeeded.

## Temporal engine (optional)

The same trip can run as a durable Temporal workflow. The conversation survives
restarts, A2A calls are retried, a failed hotel leaves no lone flight unless you want it (saga), and idle
trips expire. Details: [docs/TEMPORAL.md](docs/TEMPORAL.md).

```powershell
pip install temporalio
```
```powershell
python main.py temporal-demo
```
```powershell
python main.py temporal-demo --hotel-down
```

With your own Temporal server (`temporal server start-dev`), run
`python main.py temporal-worker` in one terminal and `python main.py temporal-chat` in
another. Resume a trip later with `--trip-id`. Add `--orchestrator claude` to let Claude
drive the conversation inside the workflow. Each Claude call is a Temporal activity.

## Web chat UI

```powershell
pip install temporalio fastapi uvicorn
```
```powershell
python main.py web
```

Open http://127.0.0.1:8000. One process runs Temporal, the worker, the agents and the
UI. The left pane is your chat with the Travel Agent, sent as workflow Updates. The right
pane shows the live agent-to-agent traffic (A2A requests and responses, data hand-offs,
booking artifacts), streamed over SSE. Reloading the page resumes the trip. Use
`--allow-claude` to offer the Claude orchestrator with streamed replies, and
`--temporal-ui` to also open the Temporal Web UI. See
[docs/TEMPORAL.md](docs/TEMPORAL.md#web-chat-ui).

## RAG help desk (LangChain)

A third specialist, the **Help Desk Agent**, answers travel questions with
retrieval-augmented generation. It uses LangChain loaders and splitters, FastEmbed
embeddings (local, free), an embedded **Qdrant** vector store with hybrid dense + BM25
search, and a LangChain chain that has **Claude Sonnet** write a cited answer. Its
knowledge is a help guide written for this sample (baggage, cancellations, check-in, visas,
hotels…) and, optionally, Wikivoyage guides for every city in the inventory
(CC BY-SA 4.0).

```powershell
pip install -r requirements.txt
```
```powershell
python main.py ingest --wikivoyage
```
```powershell
python main.py ask "How much luggage can I check in?"
```

In `chat`, `demo` and the web UI, just ask: questions go to the help desk, even halfway
through a booking, and the booking then continues. Answers quote the sources offline by
default. Sonnet writes them in `--mode claude` or with `--rag-llm sonnet` (needs
`ANTHROPIC_API_KEY`). Claude doesn't make embeddings, so an open-source model does that
part. Details: [docs/RAG.md](docs/RAG.md). For how RAG, embeddings and vector search
work, with real numbers from this project, see [docs/HOW_RAG_WORKS.md](docs/HOW_RAG_WORKS.md).

## Durable agents (Postgres)

Set `A2A_DATABASE_URL` and the agents keep their tasks, conversations and bookings in
Postgres. You can then stop an agent mid-booking and continue on another copy, without
booking twice. See [docs/DURABLE_AGENTS.md](docs/DURABLE_AGENTS.md).

## Distributed setup

Run every part as its own container, and everything a trip needs twice, then kill one and watch
the trip continue. See
[docs/DISTRIBUTED.md](docs/DISTRIBUTED.md).

```powershell
docker compose -f deploy/distributed/docker-compose.yml up -d --build --wait
```

## Clean failover

Restart or upgrade every container while people are booking, without an error: clean stops, a
Postgres follower that has every confirmed booking, two Temporal servers, separate database logins,
and checked backups. See [docs/FAILOVER.md](docs/FAILOVER.md).

```powershell
python deploy/distributed/roll.py
```

## Two regions

A second region holds a live copy and takes over with one command. A lost region that comes back
can't book anything, and bookings that the copy missed come back from the supplier. See
[docs/REGIONS.md](docs/REGIONS.md).

```powershell
python deploy/geo/region.py start
```

## Notice and repair

Metrics from every service, alerts for what doesn't heal by itself, repair commands that record who
did what, and a runbook whose commands are tested against the broken system. See
[docs/MONITORING.md](docs/MONITORING.md) and [docs/RUNBOOK.md](docs/RUNBOOK.md).

```powershell
python main.py temporal-attention
```

## Controls

Tokens and permissions between services, approval of expensive bookings by a person, limits
on tokens, cost and time, an append-only event log, and one trace per trip. See
[docs/CONTROLS.md](docs/CONTROLS.md).

## Rollback and lost replies

If something fails halfway, no booking is left that the trip doesn't know about: the rollback
goes on in the background until it has worked, lost replies are cleared up before anything new is
booked, and an hourly check looks for leftovers. See [docs/SAGAS.md](docs/SAGAS.md).

## Slow and dead agents

Each call has a time budget, a circuit breaker stops calls to an agent that keeps failing, and
each agent has its own lane, so that a hanging one holds up only the trips that need it. If something is down, the traveller gets
a choice or an honest message, and the trip goes on when it is back. See [docs/OUTAGES.md](docs/OUTAGES.md).

## Parallel search

Hotels can be searched while the flight search runs. This is off by default, because it only
helps with slow suppliers. See the measurements in
[docs/TEMPORAL.md](docs/TEMPORAL.md#parallel-hotel-search-optional).

## Deploy for free

A single container runs the whole demo (Temporal, worker, agents, UI). See
[docs/DEPLOY.md](docs/DEPLOY.md) for Hugging Face Spaces, Render (`render.yaml`) and an
Oracle Cloud Always Free VM (`deploy/oracle/docker-compose.yml`, where trips survive
restarts).

```powershell
docker build -t travel-a2a .
```
```powershell
docker run --rm -p 7860:7860 travel-a2a
```

## Tests

```powershell
python -m pip install pytest
```
```powershell
python -m pytest -q
```

The tests cover the protocol (task continuation, terminal tasks, errors,
cancel), the NLU extractors, each specialist's multi-turn flow, end-to-end
orchestration in-process and over HTTP, and the Claude tool loop (with a fake
client, no network). With `temporalio` installed, `tests/test_temporal_workflow.py` also
runs the workflow on a throwaway local Temporal server. The tests cover a worker restart
mid-trip plus a replay determinism check, saga compensation, idle expiry and cancel. `tests/test_any_agents.py` breaks connections, loses replies and refuses steps while
plans run with other agents.
Without `temporalio`, those tests are skipped.

The offline evals replay saved conversations with scripted Claude replies and score both the
result and the path taken. They need no API key. See [docs/EVALS.md](docs/EVALS.md).

```powershell
python -m evals
```

The failover tests kill containers of the distributed setup in the middle of a trip. They need
Docker and only run on request: see [docs/DISTRIBUTED.md](docs/DISTRIBUTED.md#failover-tests).

## Project layout

```
main.py                    the command line
examples/order/            three agents that are not about travel, and their plan
travel_a2a/temporal/plan.py, agent_workflow.py   plans with any agents
travel_a2a/agents/action.py   make an agent out of plain functions
travel_a2a/a2a/            protocol: models, server (JSON-RPC), client, HTTP
travel_a2a/storage/        agent state: in memory (default) or Postgres
travel_a2a/services/       mock FlightService / HotelService
travel_a2a/brains/         SlotFillingBrain (offline), ClaudeToolBrain, extractors
travel_a2a/agents/         FlightAgent, HotelAgent, HelpAgent (RAG), TravelAgent, trip_logic
travel_a2a/rag/            LangChain RAG: loaders, FastEmbed, Qdrant store, answer chain, guides/
travel_a2a/temporal/       TripWorkflow, activities, worker, CLI (optional engine)
travel_a2a/web/            FastAPI app + single-page chat UI (SSE live events)
travel_a2a/events.py       event channel: A2A traffic + LLM tokens -> UI
travel_a2a/auth.py, permit.py, usage.py, eventlog.py, telemetry.py   the controls
travel_a2a/breaker.py, monitor.py, metrics.py   circuit breakers, alerts
travel_a2a/region.py, supplier.py   two regions
deploy/                    containers, monitoring, second region
docs/                      the guides listed above
evals/                     offline evals: saved conversations, scripted Claude, scoring
tests/
```
