# Project Plan — Agent-to-Agent Travel Booking

## 1. Goal

Build a small, readable Python sample that demonstrates:

1. **Agent-to-agent (A2A) interaction** — independent agents that discover each
   other through *Agent Cards* and exchange *Messages* / *Tasks* over a
   protocol modelled on the open [A2A protocol](https://a2a-protocol.org)
   (JSON-RPC 2.0 `SendMessage`, `GetTask`, `CancelTask`).
2. **Multi-turn conversations** — at two levels:
   - *User ↔ Travel Agent*: the user chats over many turns.
   - *Travel Agent ↔ Specialist Agents*: a remote task can pause in the
     `TASK_STATE_INPUT_REQUIRED` state, and the orchestrator continues the **same task**
     (same `taskId` / `contextId`) once it has the missing answer.
3. A realistic domain: booking an **airline ticket** and a **hotel** for one trip,
   where data produced by one agent (the flight booking) is handed to the other
   (the hotel agent pre-fills city, check-in date and guests).

## 2. Scope

| In scope | Out of scope |
|---|---|
| 3 agents: Travel (orchestrator), Flight, Hotel | Real airline / hotel APIs (mock inventory) |
| In-process **and** HTTP transports | Auth, payments, persistence to a database |
| Offline deterministic mode (no API key) | Streaming (`message/stream`) / push notifications |
| Claude-powered mode (Anthropic SDK, tool use) | Web UI (CLI only) |
| Interactive chat + scripted demo + tests | Production deployment |

## 3. Milestones

| # | Milestone | Deliverable |
|---|---|---|
| M1 | Design | `docs/PLAN.md`, `docs/ARCHITECTURE.md`, `docs/SYSTEM_DESIGN.md` |
| M2 | A2A core | `a2a/models.py` (Card, Message, Part, Task, Artifact), `a2a/server.py` (JSON-RPC dispatcher + task store), `a2a/client.py` (client + in-process/HTTP transports), `a2a/http.py` |
| M3 | Domain services | Mock `FlightService`, `HotelService` with deterministic inventory and bookings |
| M4 | Specialist agents | `FlightAgent`, `HotelAgent` — slot-filling multi-turn brains (rule-based) and a Claude tool-use brain |
| M5 | Orchestrator | `TravelAgent` — routes user turns to remote tasks, relays questions, hands flight data to hotel agent, summarises itinerary |
| M6 | CLI | `main.py chat`, `main.py demo`, `main.py serve` with `--mode mock|claude` and `--transport inproc|http` |
| M7 | Tests | Protocol, each agent's multi-turn flow, end-to-end orchestration, HTTP transport |

## 4. Run modes

| Mode | Brain | Needs | Use |
|---|---|---|---|
| `mock` (default) | Deterministic slot-filling + regex NLU | Nothing | Learning the protocol, tests, CI |
| `claude` | Claude (`claude-opus-5-5`) with tool use, manual agentic loop | `pip install anthropic` + credentials | Natural-language conversations |

Both modes share the *same* A2A protocol, transports, services and task
lifecycle — only the "brain" that decides what to say changes.

## 5. Risks & mitigations

| Risk | Mitigation |
|---|---|
| LLM output non-deterministic → flaky tests | Tests run in `mock` mode; task state is decided by code (was a booking made?), not by the LLM |
| Agents lose track of multi-turn context | Server keeps per-task history; brains keep per-`contextId` state |
| Orchestrator mixes up which remote task to continue | Orchestrator stores `{agent → (taskId, contextId, state)}` and only reuses non-terminal tasks |
| Windows console / ports | Pure stdlib HTTP server, configurable ports, ANSI colour can be disabled (`--no-color`) |
