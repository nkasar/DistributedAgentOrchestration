# System Design

## 1. Protocol (A2A v1.0, JSON-RPC 2.0 binding)

The agents speak the [A2A protocol v1.0](https://a2a-protocol.org/latest/specification/)
over its JSON-RPC binding. The implementation is our own (stdlib only, no SDK), so it
stays readable. Streaming, push notifications and the extended Agent Card are not
implemented. The card says so, and those methods return the matching A2A errors.

### 1.1 Discovery: Agent Card

`GET {agent_url}/.well-known/agent-card.json`

```json
{
  "name": "Flight Agent",
  "description": "Searches airline inventory and books flight tickets. ...",
  "version": "1.0.0",
  "supportedInterfaces": [
    {"url": "http://127.0.0.1:8001/", "protocolBinding": "JSONRPC", "protocolVersion": "1.0"}
  ],
  "capabilities": {"streaming": false, "pushNotifications": false, "extendedAgentCard": false},
  "defaultInputModes": ["text/plain", "application/json"],
  "defaultOutputModes": ["text/plain", "application/json"],
  "skills": [
    {"id": "book_flight", "name": "Book a flight",
     "description": "Find one-way flights between two cities and book the one the traveller picks.",
     "tags": ["travel", "flight", "booking"],
     "examples": ["Fly from New York to Paris on 2026-12-15 for 2 people"]},
    {"id": "cancel_booking", "name": "Cancel a flight booking", "...": "...",
     "tags": ["travel", "flight", "cancellation"], "inputModes": ["application/json"]}
  ]
}
```

The client reads the card first and sends JSON-RPC calls to the URL in
`supportedInterfaces` (the first JSONRPC entry).

### 1.2 Methods

Every call carries the header `A2A-Version: 1.0` (or the `A2A-Version` query
parameter). A missing header means `0.3`, which this server rejects with
`VersionNotSupportedError`.

| Method | Params | Result |
|---|---|---|
| `SendMessage` | `{"message": Message, "configuration"?: {"historyLength"}}` | `{"task": Task}` |
| `GetTask` | `{"id": taskId, "historyLength"?}` | `Task` |
| `ListTasks` | `{"contextId"?, "status"?, "pageSize"? (1-100, default 50), "pageToken"?, "historyLength"?, "includeArtifacts"?}` | `{"tasks", "nextPageToken", "pageSize", "totalSize"}` |
| `CancelTask` | `{"id": taskId}` | `Task` (state `TASK_STATE_CANCELED`) |
| `SendStreamingMessage`, `SubscribeToTask` | | error `-32004` |
| `*TaskPushNotificationConfig*` | | error `-32003` |
| `GetExtendedAgentCard` | | error `-32007` |

Errors are JSON-RPC error objects. A2A errors add a `data` array holding a
`google.rpc.ErrorInfo`:

```json
{"code": -32001, "message": "task not found: abc",
 "data": [{"@type": "type.googleapis.com/google.rpc.ErrorInfo", "reason": "TASK_NOT_FOUND",
           "domain": "a2a-protocol.org", "metadata": {"taskId": "abc", "timestamp": "..."}}]}
```

| Code | Name | When |
|---|---|---|
| -32700 / -32600 / -32601 / -32602 / -32603 | standard JSON-RPC | parse, request, method, params, internal |
| -32001 | TaskNotFoundError | unknown task id |
| -32002 | TaskNotCancelableError | `CancelTask` on a task that is already terminal |
| -32003 | PushNotificationNotSupportedError | push config methods or `taskPushNotificationConfig` |
| -32004 | UnsupportedOperationError | `SendMessage` to a terminal task; streaming methods |
| -32007 | ExtendedAgentCardNotConfiguredError | `GetExtendedAgentCard` |
| -32009 | VersionNotSupportedError | `A2A-Version` is not 1.0 |

The spec's Section 5.4 table, which lists these codes, was only read through a
summary. The error names are confirmed verbatim; the numbers are not.

### 1.3 Data model

```mermaid
classDiagram
    class AgentCard { name; description; version; supportedInterfaces[]; capabilities; skills[] }
    class Message { role: ROLE_USER|ROLE_AGENT; parts[]; messageId; contextId; taskId }
    class Part { exactly one of text | data | raw | url; mediaType; filename }
    class Task { id; contextId; status; history[]; artifacts[] }
    class TaskStatus { state: TASK_STATE_*; message; timestamp }
    class Artifact { artifactId; name; parts[] }
    Task --> TaskStatus
    Task --> "many" Message : history
    Task --> "many" Artifact
    Message --> "many" Part
    Artifact --> "many" Part
```

* **`contextId`** groups every message of one conversation between two agents.
* **`taskId`** identifies one unit of work (e.g. "book a flight"). A task can
  span many turns while it is `TASK_STATE_INPUT_REQUIRED`.
* There is no `kind` field in v1.0: a part is a text part because it has `text`, e.g.
  `{"text": "hi"}`. **A data part** (`{"data": {...}, "mediaType": "application/json"}`)
  carries structured JSON. It is used by the orchestrator to
  hand known facts (destination, dates, guests) to the hotel agent, and by the
  specialists to return a machine-readable booking in an `Artifact`.

### 1.4 Task lifecycle

```mermaid
stateDiagram-v2
    [*] --> SUBMITTED : SendMessage (no taskId)
    SUBMITTED --> WORKING
    WORKING --> INPUT_REQUIRED : agent needs more info
    INPUT_REQUIRED --> WORKING : SendMessage (same taskId)
    WORKING --> COMPLETED : booking created
    WORKING --> FAILED : error
    INPUT_REQUIRED --> CANCELED : CancelTask or "cancel"
    COMPLETED --> [*]
    FAILED --> [*]
    CANCELED --> [*]
```

On the wire each state carries the `TASK_STATE_` prefix (`TASK_STATE_INPUT_REQUIRED`).
`TASK_STATE_REJECTED` and `TASK_STATE_AUTH_REQUIRED` exist in the model, but these agents
never use them. Terminal states (`COMPLETED`, `FAILED`, `CANCELED`, `REJECTED`) cannot
receive new messages (`-32004`). The client must start a new task, and it may reuse the
`contextId`. For compatibility, the code still reads the old lowercase names
(`input-required`) from saved state, such as Temporal history.

## 2. Multi-turn flow (end to end)

```mermaid
sequenceDiagram
    actor User
    participant T as Travel Agent
    participant F as Flight Agent
    participant H as Hotel Agent

    User->>T: "Fly me from New York to Paris on Dec 15, 2 people, plus a hotel"
    T->>F: SendMessage (new task, text)
    F-->>T: Task#f1 input-required "Here are 3 flights… which one?"
    T-->>User: relays options
    User->>T: "the cheapest"
    T->>F: SendMessage (taskId=f1)
    F-->>T: Task#f1 input-required "Name of the lead passenger?"
    T-->>User: relays question
    User->>T: "Ada Lovelace"
    T->>F: SendMessage (taskId=f1)
    F-->>T: Task#f1 completed + Artifact{booking}
    Note over T: extracts destination, date, passengers, name
    T->>H: SendMessage (new task, text + data{city, check_in, guests, guest_name})
    H-->>T: Task#h1 input-required "How many nights?"
    T-->>User: relays question
    User->>T: "4 nights"
    T->>H: SendMessage (taskId=h1)
    H-->>T: Task#h1 input-required "Here are 3 hotels… which one?"
    T-->>User: relays options
    User->>T: "option 2"
    T->>H: SendMessage (taskId=h1)
    H-->>T: Task#h1 completed + Artifact{booking}
    T-->>User: Itinerary summary + total price
```

## 3. Component design

### 3.1 `A2AServer`
* Holds an agent and its `Storage`: in memory, or Postgres ([DURABLE_AGENTS.md](DURABLE_AGENTS.md)).
* `handle_rpc(request: dict, a2a_version: str | None, *, caller) -> dict` validates JSON-RPC and the
  `A2A-Version`, then dispatches by method. The HTTP binding passes the header value;
  the in-process transport passes `"1.0"`.
* `SendMessage`: create or continue a task → append the incoming message to
  history → set `WORKING` → call `agent.process(task, message)` → return `{"task": ...}`.
  The call is always blocking: the agent finishes the turn before the server replies.
  Exceptions inside the agent set the task to `FAILED` (never crash the server).

### 3.2 `BaseAgent`
```python
class BaseAgent(ABC):
    card: AgentCard
    def process(self, task: Task, message: Message) -> None: ...
    # helpers: self.respond(task, text, state, data=None), self.add_artifact(...)
```

### 3.3 `SlotFillingBrain` (offline brain)
Per-task session (one booking per task): `slots`, `options`, `selected`,
`pending` (the slot just asked for), `done`.

On every turn:
1. Merge structured `data` parts into slots (pre-fill from other agents).
2. Run **explicit** extractors on the text for all slots ("from X", "on DATE",
   "3 nights"); run the **bare** extractor only for the slot that was just asked
   for ("Paris", "2"). Explicit changes to search slots after options were shown
   trigger a re-search ("actually make it Dec 16").
3. If a search slot is missing → ask its question (`input-required`).
4. If no options yet → search and list them (`input-required`).
5. If nothing selected → parse a choice ("2", "second", "cheapest").
6. If a booking slot is missing (e.g. traveller name) → ask.
7. Book → `completed` with an `Artifact`.

The domain (flight vs hotel) is a `DomainSpec`: list of slots, search function,
book function, option formatter. The same brain serves both agents.

### 3.4 `ClaudeToolBrain` (LLM brain)
* Model `claude-opus-5-5` via the official `anthropic` SDK, manual agentic
  loop: call → execute `tool_use` blocks → return `tool_result`s → repeat until
  `end_turn`. Full `response.content` is appended to history (keeps thinking
  blocks valid).
* Server-side refusal fallbacks are enabled by default
  (`fallbacks="default"`, beta `server-side-fallback-2026-07-01`).
* History is kept per `contextId`, so the model sees the whole conversation.
* Bookings go through a `BookingPermit`, which checks the caller's permission and the
  approval limit ([CONTROLS.md](CONTROLS.md)).
* The brain reports `booked=True` when a `book_*` tool succeeded in this turn;
  the agent maps that to `completed`, otherwise `input-required`.

### 3.5 `TravelAgent` (orchestrator)
Keeps, per user session, a `RemoteTaskRef` for each specialist
(`taskId`, `contextId`, `state`). When it sends a message to a specialist it
**continues** the stored task if it is still `input-required`, otherwise starts
a new task in the same `contextId`.

* **mock mode** — phase machine: `flight` → `offer_hotel` (skipped if the user
  already asked for a hotel) → `hotel` → `done`.
* **claude mode** — Claude sees the Agent Cards in its system prompt and has a
  single tool `send_to_agent(agent, message, data?)`.

## 4. Non-functional design

| Concern | Approach |
|---|---|
| Observability | `Tracer` prints every A2A request/response (method, taskId, state, text) in colour; `--quiet` disables. One OpenTelemetry trace per trip and an append-only event log ([CONTROLS.md](CONTROLS.md)) |
| Security | Bearer tokens with permissions per caller, checked where the action happens |
| Determinism | Mock inventory derives prices/times from a hash of the search inputs |
| Concurrency | `ThreadingHTTPServer`; one turn at a time per conversation (`Storage.turn`) |
| Failure isolation | Agent exceptions → task `failed` with error text; client raises `A2AError` on JSON-RPC errors |
| Extensibility | New specialist = new `DomainSpec` + Agent Card; orchestrator in Claude mode picks it up from the card |

### Reliability additions (used by the Temporal engine)

* **Idempotent `SendMessage`**: the server records each `messageId`; a repeated
  `messageId` returns the original task without re-running the turn.
* **`cancel_booking`**: each specialist accepts the structured request
  `{"action": "cancel_booking", "confirmation": "..."}`, advertised as a skill on its
  Agent Card. It cancels the booking and is idempotent.
* **Durable orchestration, retries, saga compensation and idle expiry**: see
  [TEMPORAL.md](TEMPORAL.md).

## 5. Path to production (not implemented)

* Replace the static service tokens with short-lived ones (OAuth 2.0 or mTLS), and add a
  login for travellers.
* Or switch to the official A2A Python SDK (`a2a-python`) to get gRPC and HTTP+JSON
  bindings too.
* `SendStreamingMessage` / `SubscribeToTask` (SSE) for long-running searches; push notifications.
* Real supplier APIs behind the service interfaces.
