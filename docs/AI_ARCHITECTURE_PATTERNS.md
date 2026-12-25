# AI architecture patterns

This guide covers the common ways to build applications around large language models
(LLMs): how the model, your code, your data and other services fit together. It does not
cover neural-network architectures such as transformers or CNNs.

Each pattern has a simple diagram, when to use it, its trade-offs, and where this project
(the A2A travel sample) uses it.

The patterns build on each other, from simple to complex:

```mermaid
flowchart LR
    A["Building blocks<br/>1-3"] --> B["Workflows<br/>4-8"] --> C["Agents<br/>9-11"] --> D["Production<br/>12-17"]
```

| # | Pattern | In one sentence |
|---|---|---|
| 1 | Single call | One prompt in, one answer out |
| 2 | Structured output | The model fills a schema your code can read |
| 3 | Tool use | The model asks your code to run a function |
| 4 | Prompt chaining | Fixed steps, each the input of the next |
| 5 | Routing | Classify the request, send it to a specialist |
| 6 | Parallelization | Several calls at once, then combine |
| 7 | RAG | Search your documents, answer from what was found |
| 8 | Evaluator-optimizer | One call drafts, another checks, repeat |
| 9 | Agent loop | The model chooses the next tool call until done |
| 10 | Orchestrator-workers | One agent splits the work and hands it out |
| 11 | Multi-agent systems | Several agents, each with its own job, talking to each other |
| 12 | Memory | What the system remembers between turns and sessions |
| 13 | Human in the loop | A person approves or supplies information |
| 14 | Guardrails | Checks before and after the model |
| 15 | Durable execution | Long tasks survive crashes and restarts |
| 16 | Streaming | Show progress and text while the work runs |
| 17 | Model gateway | One layer for model choice, fallback, caching and cost |

**Workflow or agent?** In a *workflow*, your code decides the steps and the model fills
them in. In an *agent*, the model decides the steps. Workflows are cheaper, faster and
easier to test. Use an agent only when you can't write the steps down in advance.

---

## Part 1: Building blocks

### 1. Single call

The simplest pattern: build a prompt, call the model, show the answer.

```mermaid
flowchart LR
    U([User]) --> P[Build prompt] --> M[LLM] --> R([Answer])
```

* **Use it for:** summarizing, translating, classifying, drafting, answering from text that
  is pasted into the prompt.
* **Trade-offs:** cheap and easy to test. The model only knows its training data and what
  you put in the prompt.
* **Tip:** most of the quality comes from the prompt: a clear task, the relevant context,
  examples, and the format you want back.

### 2. Structured output

The model returns data that matches a schema (usually JSON) instead of free text, so code
can use it directly.

```mermaid
flowchart LR
    T([Text]) --> M["LLM<br/>+ JSON schema"] --> J["{ city: Paris,<br/>date: 2026-12-15 }"] --> C[Your code]
```

* **Use it for:** extracting fields, classifying into fixed labels, filling forms, the input
  of the next step in a pipeline.
* **Trade-offs:** always validate the result: a value can still be wrong even when the
  shape is right.
* **In this project:** the flight and hotel agents accept a structured `data` part (for
  example the trip's city and dates) next to the text.

### 3. Tool use (function calling)

You describe functions to the model. Instead of answering, it can reply with a request to
call one, with arguments. Your code runs the function and sends the result back.

```mermaid
sequenceDiagram
    participant App as Your code
    participant LLM
    participant Tool as search_flights()
    App->>LLM: question + tool descriptions
    LLM-->>App: call search_flights(from=LHR, to=NRT)
    App->>Tool: run it
    Tool-->>App: 3 flights
    App->>LLM: tool result
    LLM-->>App: "The cheapest is 640 USD..."
```

* **Use it for:** live data (prices, weather, stock), actions (book, send, update), maths
  and anything the model can't know or shouldn't guess.
* **Trade-offs:** the model chooses the arguments, so treat them as untrusted input:
  validate them and limit what each tool can do.
* **In this project:** in Claude mode the flight agent has `search_flights` and
  `book_flight`; the Travel Agent has one tool, `send_to_agent`.

**MCP (Model Context Protocol)** is an open standard for tools. A tool is written once as an
MCP server, and any MCP-aware app can use it.

---

## Part 2: Workflows (your code decides the steps)

### 4. Prompt chaining

Split a task into fixed steps. Each step is one model call (or plain code), and its output
is the next step's input. Checks can sit between steps.

```mermaid
flowchart LR
    I([Input]) --> S1[Outline] --> G{Check} -->|ok| S2[Draft] --> S3[Translate] --> O([Output])
    G -->|fails| X([Stop or retry])
```

* **Use it for:** tasks with clear stages: outline, then write, then edit.
* **Trade-offs:** each call is simpler and easier to test, but the whole takes longer, and a
  mistake early on flows through every later step.

### 5. Routing

Classify the request first, then send it to the handler built for that kind of request.
The classifier can be a small model, an LLM call or plain rules.

```mermaid
flowchart LR
    Q([Request]) --> R{Router}
    R -->|booking| F[Flight agent]
    R -->|hotel| H[Hotel agent]
    R -->|question| D[Help desk]
    R -->|simple| S["Small, cheap model"]
```

* **Use it for:** different request types that need different prompts, tools or models;
  sending easy requests to a cheaper model.
* **Trade-offs:** a wrong route gives a confident wrong answer. Log the routing decisions
  and test the router on its own.
* **In this project:** `trip_logic.mock_turn` routes with deterministic rules. Questions go
  to the help desk, bookings to the flight or hotel agent.

### 6. Parallelization

Run several calls at the same time. Two variants:

* **Sectioning:** different parts of the job at once (for example a safety check while the
  answer is written).
* **Voting:** the same job several times, then compare (for example three reviewers, and
  majority wins).

```mermaid
flowchart LR
    I([Input]) --> A[Call A] & B[Call B] & C[Call C]
    A & B & C --> M[Combine or vote] --> O([Output])
```

* **Use it for:** speed when the parts are independent; more confidence on hard decisions.
* **Trade-offs:** costs more calls. Combining results needs its own rules.
* **In this project:** an optional hotel search during the flight search
  ([TEMPORAL.md](TEMPORAL.md#parallel-hotel-search-optional)).

### 7. Retrieval-augmented generation (RAG)

Search your own documents for the passages that match the question, put them in the prompt,
and have the model answer only from them, with citations.

```mermaid
flowchart LR
    subgraph Ahead["Ahead of time"]
        D[Documents] --> C[Split into chunks] --> E[Embed] --> V[(Vector store)]
    end
    subgraph Each["Each question"]
        Q([Question]) --> QE[Embed] --> S[Search]
        S --> P[Prompt + top chunks] --> L[LLM] --> A([Cited answer])
    end
    V --> S
```

* **Use it for:** private or frequently changing knowledge: policies, manuals, tickets,
  product data. Answers that must be checkable.
* **Trade-offs:** the answer can only be as good as the search. Chunking, the embedding
  model and hybrid search (meaning + keywords) matter a lot.
* **Variants:**
    * **Hybrid search** combines meaning (dense vectors) and keywords (BM25).
    * **Re-ranking** uses a second model to re-order the top results.
    * **Agentic RAG** lets the model decide what to search for, and when to search again.
    * **GraphRAG** builds a graph of entities and their links for questions that span many
      documents.
* **In this project:** the Help Desk Agent, explained step by step in
  [HOW_RAG_WORKS.md](HOW_RAG_WORKS.md).

**RAG, fine-tuning or a better prompt?**

| You need… | Use |
|---|---|
| The model to know facts that change or are private | RAG |
| A different style, format or narrow skill, shown by many examples | Fine-tuning |
| Better results on a task the model can already do | Prompting first: it's the cheapest |

### 8. Evaluator-optimizer (reflection)

One call writes a draft. A second call (or code, such as tests) checks it against clear
criteria and gives feedback. The writer revises until the check passes or a limit is
reached.

```mermaid
flowchart LR
    T([Task]) --> G[Generator] --> E{Evaluator}
    E -->|feedback| G
    E -->|passes| O([Output])
```

* **Use it for:** code (run the tests), translation, writing to a rubric: anything where
  checking is easier than writing.
* **Trade-offs:** several calls per answer, so slower and more expensive. Always set a
  maximum number of rounds.

---

## Part 3: Agents (the model decides the steps)

### 9. Agent loop (ReAct)

The model works in a loop: think, call a tool, look at the result, decide what to do next.
It stops when it has the answer, or when a limit (steps, time, cost) is hit. The name ReAct
comes from "reason + act".

```mermaid
flowchart LR
    G([Goal]) --> T[LLM decides]
    T -->|tool call| A[Run tool] --> O[Result] --> T
    T -->|done| R([Answer])
```

* **Use it for:** open-ended tasks where the steps depend on what is found: research,
  debugging, customer support with many possible paths.
* **Trade-offs:** harder to predict, test and budget. Errors can add up over many steps.
  Give it good tools, clear stopping rules and limits.
* **In this project:** `ClaudeToolBrain` runs this loop for the flight and hotel agents in
  Claude mode.

### 10. Orchestrator-workers

A central LLM (the orchestrator) looks at the task, decides which subtasks are needed, sends
each one to a worker, and combines the results. Unlike parallelization, the subtasks are
chosen at run time.

```mermaid
flowchart TB
    U([Task]) --> O[Orchestrator]
    O --> W1[Worker 1] & W2[Worker 2] & W3[Worker 3]
    W1 & W2 & W3 --> O
    O --> R([Combined result])
```

* **Use it for:** tasks whose parts you can't list in advance: changing many files, research
  across many sources.
* **Trade-offs:** the orchestrator is a single point of failure, and each hand-off loses
  some context. Give workers complete, self-contained instructions.
* **In this project:** the Travel Agent in Claude mode is the orchestrator. Through
  `send_to_agent` it decides which specialist to call and with what message.

### 11. Multi-agent systems

Several agents, each with its own instructions, tools and often its own team or service,
work together. Three common shapes:

```mermaid
flowchart TB
    subgraph S1["Supervisor (hierarchical)"]
        SV[Supervisor] --> A1[Agent] & A2[Agent]
    end
    subgraph S2["Hand-off (peer to peer)"]
        B1[Agent] --> B2[Agent] --> B3[Agent]
    end
    subgraph S3["Shared workspace (blackboard)"]
        C1[Agent] & C2[Agent] --> BB[(Shared state)]
    end
```

* **Supervisor:** one agent assigns work and checks results. Easiest to control.
* **Hand-off:** an agent passes the conversation to the right colleague, as a support desk
  transfers a call.
* **Shared workspace:** agents read and write a shared state or message board, and pick up
  work they can do.

Two open protocols connect the pieces:

```mermaid
flowchart LR
    A[Agent A] <-->|"A2A: agent to agent"| B[Agent B]
    A -->|"MCP: agent to tool"| T[(Tools and data)]
```

* **A2A (Agent2Agent)** lets agents built by different teams discover each other (Agent
  Cards) and exchange tasks and messages.
* **MCP** connects an agent to tools and data sources.

* **Use it for:** separate domains owned by separate teams, different security rights
  (only the payment agent can pay), or a context too large for one agent.
* **Trade-offs:** more moving parts, more latency and harder debugging. Many tasks that seem
  to need several agents work better as one agent with good tools. Start with one.
* **In this project:** the whole sample is this pattern: a Travel Agent supervising Flight,
  Hotel and Help Desk agents over A2A.

---

## Part 4: Production patterns

These wrap around any of the patterns above.

### 12. Memory

An LLM keeps nothing between calls, so the application decides what to remember.

```mermaid
flowchart LR
    Q([New message]) --> B[Build context]
    ST[("Short-term:<br/>this conversation")] --> B
    LT[("Long-term:<br/>facts, preferences")] --> B
    B --> L[LLM] --> R([Reply])
    R -->|save what matters| ST & LT
```

| Kind | Holds | Typical method |
|---|---|---|
| Short-term (working) | the current conversation | send recent messages; summarize or trim older ones |
| Long-term | facts and preferences across sessions | a database or vector store, searched like RAG |
| Task state | where a multi-step job stands | a workflow engine or database (pattern 15) |

* **Trade-offs:** more context costs more and can distract the model. Remember only what's
  useful, and let users see and delete what's stored about them.
* **In this project:** each A2A `contextId` keeps its history. The help desk keeps the last
  four questions and answers for follow-ups.

### 13. Human in the loop

The system stops and asks a person: to approve a risky action, to fill in missing details,
or to review a low-confidence answer.

```mermaid
flowchart LR
    A[Agent] --> D{Risky or unsure?}
    D -->|no| X[Act]
    D -->|yes| H[/Ask a person/] -->|approve or answer| X
    H -->|reject| S([Stop])
```

* **Use it for:** payments, sending messages, deleting data, legal or medical answers, and
  any time required information is missing.
* **Trade-offs:** slower, and people approve without reading if asked too often. Ask only
  when it matters.
* **In this project:** a specialist returns `TASK_STATE_INPUT_REQUIRED` with a question
  ("Which flight?") and waits for the traveller's answer. Bookings above a price limit wait
  for an approver ([CONTROLS.md](CONTROLS.md#approval-of-expensive-bookings)).

### 14. Guardrails

Checks on the way in and the way out, done with plain code, small classifiers or another
model.

```mermaid
flowchart LR
    I([Input]) --> IG{"Input checks:<br/>abuse, injection,<br/>personal data"} --> L[LLM] --> OG{"Output checks:<br/>schema, facts,<br/>policy"} --> O([Output])
    IG -->|blocked| B([Polite refusal])
    OG -->|fails| B
```

* **Use it for:** every production system, sized to the risk.
* **Important ideas:**
    * Treat text from documents, web pages and tools as **data, not instructions** (prompt
      injection).
    * Give each tool the **least rights** it needs.
    * Let **code** make the important decisions, not the model's prose.
* **In this project:** whether a task is completed is decided by code ("did a booking tool
  succeed?"), never by reading what the model wrote. RAG answers must cite numbered sources.

### 15. Durable execution

Long, multi-step AI work fails partway: timeouts, rate limits, crashes, deploys. A workflow
engine records every step. After a failure it resumes where it stopped instead of starting
over, and it can undo finished steps when a later one fails (a *saga*).

```mermaid
flowchart LR
    S([Start]) --> H
    subgraph H["Every step is recorded in the event history"]
        A[Step 1: book flight] --> B[Step 2: book hotel]
        B -->|fails| C[Undo step 1: cancel flight]
    end
    B -->|ok| D([Done])
```

* **Use it for:** anything that runs for minutes or days, takes real actions, or must not
  run an action twice.
* **Trade-offs:** another system to run. Workflow code must be deterministic: model calls
  and other side effects go in activities.
* **In this project:** the Temporal engine. `TripWorkflow` survives restarts, retries A2A
  calls, and cancels the flight when the hotel fails. See [TEMPORAL.md](TEMPORAL.md).

### 16. Streaming

Send progress and partial text while the work runs, instead of one answer at the end. The
total time stays the same, but the user sees activity at once.

```mermaid
sequenceDiagram
    participant B as Browser
    participant S as Server
    participant L as LLM
    B->>S: question
    S-->>B: step: searching...
    S->>L: prompt
    L-->>S: "In" "economy" "you"...
    S-->>B: "In" "economy" "you"...
    S-->>B: done
```

* **Use it for:** chat, long answers, pipelines with slow steps.
* **Trade-offs:** guardrails that need the whole answer come too late to stop text that was
  already shown. Retries and reconnects need care so text doesn't repeat.
* **In this project:** Server-Sent Events carry the A2A traffic, Claude's text and the help
  desk's steps and answer to the web chat. See [RAG.md](RAG.md#streaming).

### 17. Model gateway

One layer between your app and the model providers. It picks the model, retries, falls back
to another model, caches answers, enforces limits and records cost.

```mermaid
flowchart LR
    App[Your apps] --> G{Gateway}
    G -->|easy| S[Small model]
    G -->|hard| B[Large model]
    G -.on error.-> F[Fallback model]
    G <--> C[(Cache)]
    G --> M[(Logs, cost, limits)]
```

* **Use it for:** more than one app or model, cost control, spending limits per team, one
  place to change models.
* **Trade-offs:** one more hop and one more thing that can fail. A semantic cache (similar
  questions get the same answer) can return a wrong answer when two questions only look
  alike.
* **In this project:** a small version: the server-side refusal fallback in
  `claude_brain.py`, and the help desk switching to quoting the guide when Sonnet fails.

---

## Choosing a pattern

Start with the simplest pattern that works, and add complexity only when tests show the need.

```mermaid
flowchart TB
    Q1{Can one prompt do it?} -->|yes| P1[Single call]
    Q1 -->|no| Q2{Does it need your data?}
    Q2 -->|yes| P2[RAG]
    Q2 -->|no| Q3{Can you list the steps?}
    P2 --> Q3
    Q3 -->|yes| P3["Workflow:<br/>chain, route, parallel"]
    Q3 -->|no| Q4{Separate domains or teams?}
    Q4 -->|no| P4[One agent with tools]
    Q4 -->|yes| P5[Multi-agent]
```

| Pattern | Cost | Speed | Predictability | Good first choice when |
|---|---|---|---|---|
| Single call | $ | fast | high | the task fits in one prompt |
| Prompt chaining | $$ | medium | high | the steps are known |
| Routing | $ | fast | high | requests come in clear types |
| Parallelization | $$$ | fast | high | parts are independent |
| RAG | $$ | medium | medium | answers come from your documents |
| Evaluator-optimizer | $$$ | slow | medium | checking is easier than writing |
| Agent loop | $$$ | slow | low | the steps depend on what's found |
| Orchestrator-workers | $$$$ | slow | low | subtasks are found at run time |
| Multi-agent | $$$$ | slow | low | domains, teams or rights are separate |

Then add the production patterns (12-17) that the risk calls for: almost always guardrails
and observability, often streaming and human approval, and durable execution for long or
real-world tasks.

## Common mistakes

* **Agents everywhere.** A fixed workflow is cheaper and easier to test. Prove you need the
  flexibility first.
* **No evaluation.** Keep a set of real example questions with good answers, and run it on
  every prompt or model change.
* **Trusting model output.** Validate tool arguments and JSON, and let code decide what
  happened.
* **Too much context.** More text isn't always better: retrieve less and retrieve better.
* **No limits.** Cap steps, tokens, time and cost for every loop.
* **No traces.** Log each call's prompt, tool calls, result, latency and cost, or you can't
  debug or improve the system.

## This project, mapped to the patterns

```mermaid
flowchart LR
    U([Traveller]) -->|"streaming (16)"| T["Travel Agent<br/>routing (5) / orchestrator (10)"]
    T -->|"A2A (11)"| F["Flight Agent<br/>agent loop + tools (3, 9)"]
    T -->|"A2A (11)"| H["Hotel Agent<br/>agent loop + tools (3, 9)"]
    T -->|"A2A (11)"| D["Help Desk<br/>RAG (7)"]
    W[("Temporal<br/>durable execution (15)")] -.runs.- T
```

| Pattern | Where |
|---|---|
| Structured output, tool use | `data` parts; `search_flights`, `book_flight`, `send_to_agent` |
| Routing | `trip_logic.mock_turn` |
| Parallelization | early hotel search (off by default) |
| RAG | Help Desk Agent ([RAG.md](RAG.md), [HOW_RAG_WORKS.md](HOW_RAG_WORKS.md)) |
| Agent loop | `ClaudeToolBrain` |
| Orchestrator-workers, multi-agent | Travel Agent plus specialists over A2A |
| Memory | history per `contextId`; trip state in the workflow |
| Human in the loop | `TASK_STATE_INPUT_REQUIRED`; approval of expensive bookings |
| Guardrails | task state decided by code; permissions per caller; limits per trip; cited sources |
| Durable execution | `TripWorkflow` with saga compensation |
| Streaming | SSE events in the web chat |
| Fallback | server-side refusal fallback; extractive help desk answers |

## Further reading

* Anthropic, *Building effective agents*: the source of the workflow names used here
  (prompt chaining, routing, parallelization, orchestrator-workers, evaluator-optimizer).
* Yao et al., *ReAct: Synergizing Reasoning and Acting in Language Models* (2022).
* Lewis et al., *Retrieval-Augmented Generation for Knowledge-Intensive NLP Tasks* (2020).
* The Model Context Protocol and A2A protocol specifications.
