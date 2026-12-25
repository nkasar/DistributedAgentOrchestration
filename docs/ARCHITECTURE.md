# Architecture

## 1. Big picture

```mermaid
flowchart LR
    U([User / CLI]) -- multi-turn chat --> T[Travel Agent<br/>orchestrator]
    T -- "A2A: SendMessage<br/>(JSON-RPC 2.0)" --> F[Flight Agent]
    T -- "A2A: SendMessage<br/>(JSON-RPC 2.0)" --> H[Hotel Agent]
    T -- "A2A: SendMessage<br/>(questions)" --> D[Help Desk Agent<br/>RAG]
    F --> FS[(FlightService<br/>mock inventory)]
    H --> HS[(HotelService<br/>mock inventory)]
    D --> KB[(Qdrant vector store<br/>help guide + Wikivoyage)]
    T -. "GET /.well-known/agent-card.json" .-> F
    T -. "GET /.well-known/agent-card.json" .-> H
```

* The **Travel Agent** is the only agent the user talks to. It is an *A2A client*
  of the specialists.
* The **Help Desk Agent** answers travel questions with retrieval-augmented
  generation (LangChain + Qdrant + FastEmbed, answers by Claude Sonnet or offline
  quotes). See [RAG.md](RAG.md).
* The **Flight Agent** and **Hotel Agent** are *A2A servers*. Each one publishes an
  **Agent Card** (name, description, skills, URL) and accepts JSON-RPC requests.
* Specialists never talk to the user directly — when they need more
  information they return a task in state **`TASK_STATE_INPUT_REQUIRED`** with a question,
  and the orchestrator relays it.

## 2. Layers

```mermaid
flowchart TB
    subgraph CLI["CLI (main.py)"]
        chat[chat] --- demo[demo] --- serve[serve]
    end
    subgraph Agents["Agents (travel_a2a/agents)"]
        travel[TravelAgent] --- flight[FlightAgent] --- hotel[HotelAgent]
    end
    subgraph Brains["Brains (travel_a2a/brains)"]
        slot[SlotFillingBrain<br/>offline, deterministic] --- claude[ClaudeToolBrain<br/>Anthropic SDK tool use]
    end
    subgraph A2A["A2A protocol (travel_a2a/a2a)"]
        models[models.py<br/>Card · Message · Part · Task · Artifact] --- server[server.py<br/>JSON-RPC dispatcher]
        server --- client[client.py<br/>A2AClient + transports]
        client --- http[http.py<br/>stdlib HTTP server]
    end
    subgraph Services["Domain services (travel_a2a/services)"]
        fsvc[FlightService] --- hsvc[HotelService]
    end
    CLI --> Agents --> Brains --> Services
    Agents --> A2A
```

| Layer | Responsibility | Depends on |
|---|---|---|
| `a2a/` | Wire format, task lifecycle, transports. Knows nothing about travel. | stdlib only |
| `services/` | Pure business logic: search inventory, create bookings. | stdlib only |
| `brains/` | Decide *what to say next* in a conversation: extract info, call services, ask follow-ups. | services |
| `agents/` | Glue: implement `BaseAgent.process(task, message)`, choose a brain, publish an Agent Card, and for the orchestrator, call other agents. | a2a, brains |
| `main.py` | Wires everything together for a run mode and transport. | all |

## 3. Transports

The orchestrator talks to specialists through an `A2AClient`, which takes a
**transport**. Swapping the transport changes nothing else.

| Transport | How it works | When |
|---|---|---|
| `InProcessTransport` | Calls `A2AServer.handle_rpc()` directly, but still **round-trips through JSON** so the payload is exactly what would go over the wire. | Default, tests |
| `HttpTransport` | `POST` JSON-RPC to the agent URL; `GET /.well-known/agent-card.json` for discovery. | `--transport http`, or agents started separately with `main.py serve` |

## 4. Brains (pluggable intelligence)

Every agent delegates conversational decisions to a *brain*:

| Brain | Used by | Behaviour |
|---|---|---|
| `SlotFillingBrain` | Flight, Hotel (mock) | Generic state machine: collect search slots → search → present options → user picks → collect booking slots → book. Slots are extracted with small regex extractors. Accepts structured `data` parts to pre-fill slots. |
| `ClaudeToolBrain` | Flight, Hotel (claude) | Claude with domain tools (`search_flights`, `book_flight`, …) in a manual agentic loop. Conversation history is kept per `contextId`. |
| `RuleBasedRouter` (inside `TravelAgent`) | Travel (mock) | Phase machine: flight → offer hotel → hotel → summary. |
| Claude orchestrator loop (inside `TravelAgent`) | Travel (claude) | Claude with one tool, `send_to_agent(agent, message, data)`, built from the discovered Agent Cards. |

**Important design rule:** the *task state* (`completed` vs `input-required`) is
always decided by code — "did a booking get created during this turn?" — never
by parsing LLM prose. This keeps the protocol reliable even in Claude mode.

## 5. Execution engines

The orchestration rules live in `agents/trip_logic.py`. They are deterministic,
with no I/O, clock or randomness, and are run by one of two engines:

| Engine | Where trip state lives | Failure handling |
|---|---|---|
| In-memory (`TravelAgent`, default) | Python dict | None: a restart loses trips |
| Temporal (`temporal/TripWorkflow`) | Temporal event history | Activity retries, saga compensation, idle expiry, resume after restart |

See [TEMPORAL.md](TEMPORAL.md).

## 6. Directory layout

```
AgnetToAgent/
├── main.py                     # CLI entry point
├── requirements.txt
├── README.md
├── docs/
│   ├── PLAN.md
│   ├── ARCHITECTURE.md
│   ├── SYSTEM_DESIGN.md
│   ├── TEMPORAL.md
│   ├── RAG.md
│   ├── CONTROLS.md             # access, approvals, limits, event log, traces
│   ├── OUTAGES.md              # time budgets, circuit breakers, lanes, overload
│   ├── REGIONS.md              # a second region: copy, takeover, conflicts
│   ├── MONITORING.md, RUNBOOK.md   # numbers, alerts, repairs; what to do when an alert fires
│   ├── EVALS.md                # offline evals
│   ├── HOW_RAG_WORKS.md        # RAG explained: embeddings, vector store, retrieval
│   ├── AI_ARCHITECTURE_PATTERNS.md  # LLM application patterns, mapped to this project
│   └── DEPLOY.md
├── evals/                      # saved conversations, scripted Claude, scoring
├── travel_a2a/
│   ├── config.py               # run settings (mode, model, ports, tokens, limits)
│   ├── auth.py                 # service tokens and permissions
│   ├── permit.py               # the gate in front of every booking
│   ├── usage.py                # tokens and cost of model calls
│   ├── eventlog.py             # append-only trip_events table
│   ├── breaker.py              # circuit breakers for agents and Claude (OUTAGES.md)
│   ├── metrics.py, monitor.py  # numbers for Prometheus; what no single service can see
│   ├── region.py               # which region is in charge, and the number that proves it
│   ├── supplier.py, supplier_app.py  # client of a supplier; a made-up one for two regions
│   ├── telemetry.py            # one OpenTelemetry trace per trip
│   ├── trace.py                # pretty printer for A2A traffic
│   ├── a2a/
│   │   ├── models.py           # AgentCard, Message, Part, Task, Artifact, TaskState
│   │   ├── server.py           # A2AServer, BaseAgent
│   │   ├── client.py           # A2AClient, InProcessTransport, HttpTransport
│   │   └── http.py             # ThreadingHTTPServer wrapper
│   ├── services/
│   │   ├── catalog.py          # known cities / IATA codes
│   │   ├── flights.py          # FlightService
│   │   └── hotels.py           # HotelService
│   ├── brains/
│   │   ├── extractors.py       # regex NLU helpers (cities, dates, counts, names)
│   │   ├── slot_brain.py       # SlotFillingBrain + DomainSpec
│   │   └── claude_brain.py     # ClaudeToolBrain (Anthropic SDK)
│   ├── agents/
│   │   ├── specialist.py       # SpecialistAgent (+ cancel_booking action)
│   │   ├── flight_agent.py
│   │   ├── hotel_agent.py
│   │   ├── help_agent.py       # Help Desk Agent: RAG answers over A2A
│   │   ├── trip_logic.py       # deterministic orchestration rules (shared)
│   │   └── travel_agent.py     # orchestrator, in-memory engine
│   ├── storage/                # agent state: in memory or Postgres (DURABLE_AGENTS.md); setup.py: database logins
│   ├── temporal/               # optional Temporal engine
│   │   ├── workflow.py         # TripWorkflow: updates, query, timer, saga, Claude turn, continue-as-new
│   │   ├── activities.py       # A2A calls + Claude call (llm_turn) as activities
│   │   ├── worker.py
│   │   ├── reconcile.py        # the bookings check, and repairs of single bookings
│   │   ├── attention.py        # what needs a person right now
│   │   ├── upgrade.py          # would running trips survive this code?
│   │   └── cli.py              # temporal-worker / temporal-chat / temporal-demo
│   ├── rag/                    # LangChain RAG: loaders, embeddings, Qdrant store, answer chain
│   │   └── guides/             # the travel help guide (Markdown)
│   ├── copies.py, stopping.py  # several copies of a service, clean stops (FAILOVER.md)
│   ├── web/                    # FastAPI + single-page chat UI (python main.py web)
│   └── events.py               # live events: A2A traffic + LLM tokens -> SSE
└── tests/
```
