# RAG help desk

New to RAG? Read [HOW_RAG_WORKS.md](HOW_RAG_WORKS.md) first. It explains embeddings,
the vector store and retrieval step by step, using this project's real numbers.

The **Help Desk Agent** answers travellers' questions with retrieval-augmented
generation (RAG). It is a third A2A specialist next to the Flight and Hotel agents, so the
Travel Agent reaches it the same way: an A2A `SendMessage` with the question, and the trip's
details as a data part.

Built with **LangChain**:

| Step | LangChain piece | Implementation |
|---|---|---|
| Load | `BaseLoader`, `Document` | `load_help_guides()` (Markdown) and `WikivoyageLoader` (MediaWiki API) in `rag/loaders.py` |
| Split | `MarkdownHeaderTextSplitter`, `RecursiveCharacterTextSplitter` | 1,000-character chunks with 150 overlap; each chunk starts with "Title > Section" |
| Embed | `Embeddings` | `FastEmbedEmbeddings` (`rag/embeddings.py`): `BAAI/bge-small-en-v1.5`, local ONNX, 384 dimensions |
| Store | `langchain_qdrant.QdrantVectorStore` | Qdrant in embedded mode (`QdrantClient(path=...)`, no server), hybrid dense + BM25 (`FastEmbedSparse`) |
| Retrieve | `similarity_search(..., filter=...)` | Top 4 chunks, with a source preference (below) |
| Generate | `ChatPromptTemplate` → `ChatAnthropic` → `StrOutputParser` (LCEL) | Claude Sonnet (`claude-sonnet-5-5`), answers only from numbered sources and cites them as [1] |

**Why not Sonnet for the embeddings?** Claude models don't produce embeddings, and the
Anthropic API has no embeddings endpoint. The vectors come from a free open-source model
that runs on your CPU, and Sonnet writes the answers. To use a hosted embedding model
instead (for example Voyage AI, which Anthropic recommends), swap the `Embeddings` class in
`open_knowledge_base()`. Any LangChain `Embeddings` works.

## How a question flows

```mermaid
sequenceDiagram
    actor User
    participant T as Travel Agent
    participant D as Help Desk Agent
    participant Q as Qdrant (hybrid)
    participant S as Claude Sonnet
    User->>T: "How much luggage can I check in?"
    Note over T: question + help topic -> help desk<br/>(the flight task stays input-required)
    T->>D: SendMessage(text, data {trip: {destination, depart_date}})
    D->>Q: hybrid search (dense + BM25), help guide first
    Q-->>D: top chunks
    D->>S: system rules + numbered sources + question (+ earlier Q&A in this context)
    S-->>D: answer with [1] citations
    D-->>T: Task COMPLETED: answer + data {sources} + artifact "answer"
    T-->>User: answer, cited sources, "your flight booking is still waiting"
```

Routing rules (deterministic, in `trip_logic.mock_turn`):

* A **question** ("…?", or starting with what/how/can/do/is…) that is not a booking request
  goes to the help desk.
* While the Flight or Hotel Agent is waiting for an answer, only questions about a **help
  topic** (baggage, visa, refund, pets, check-in, weather, sights…) are diverted. So "which
  one is nonstop?" still reaches the Flight Agent.
* After the answer, the Travel Agent reminds the traveller of the open booking question.
  The specialist's task is untouched and continues with the next message.
* "cancel FL6133B2" (or an HT… code) sends `{"action": "cancel_booking", ...}` to the right
  agent, as the help guide describes.

With the Claude orchestrator, the help desk is one more agent in the `send_to_agent` tool.
The system prompt tells Claude to send travel questions there instead of answering from
memory.

Retrieval details (`HelpAgent.process`):

* **Source preference.** Destination questions ("what to see", "get around", a city name)
  search Wikivoyage first; everything else searches the service's own help guide first. One
  chunk from the other source is added as a backup.
* **Trip context.** "What should I see *there*?" becomes "… (Paris)" using the booked
  destination that the Travel Agent sent in the data part.
* **Follow-ups.** A question starting with "and…" or "what about…" is joined to the
  previous question in the same A2A `contextId`. The previous Q&A turns are also passed to
  Sonnet as chat history.

## Answer modes

| Mode | When | Cost |
|---|---|---|
| `extractive` | default in mock mode, and whenever Sonnet is unavailable or fails | free, offline |
| `llm` (Sonnet) | `--mode claude`, or `--rag-llm sonnet` / `A2A_RAG_LLM=sonnet` | API credits; needs `ANTHROPIC_API_KEY` |

The extractive mode quotes the two most relevant passages. The artifact's `mode` field
says which mode produced an answer.

## Streaming

While it works, the agent reports progress (`events.report_progress`), so the traveller sees
activity before the answer is complete:

| Event | When | Contents |
|---|---|---|
| `help_step` | a step starts: `retrieve`, `generate` (Sonnet) or `quote` (extractive) | `step` |
| `help_sources` | right after the search | the sources, before the answer |
| `help_token` | while Sonnet writes (`chain.stream`) | `text`, `seq` (0, 1, 2…), batched to about 10 per second |

Every event carries `run`, the A2A task id. Extractive answers have no tokens, only steps.

* **Web chat:** the activity forwards the events to the trip's browsers over SSE. The POST's
  final reply replaces the streamed text. The events are *transient*: they are not kept in
  the backlog that re-renders the chat after a reload.
* **`main.py ask`:** prints the steps and the text as they arrive.
* **Sonnet fails midway:** a `quote` step tells the UI to drop the partial text, and the
  answer quotes the sources instead.
* **Claude orchestrator:** the page shows only the status, because the help desk's answer is
  input for Claude's own (streamed) reply.
* **Limit:** the listener is a context variable in the same process. A help desk reached
  over HTTP (`--help-url`) answers as before, without streaming. That would need A2A's
  `SendStreamingMessage`, which this sample doesn't implement.

## Content

* **Help guide** (`travel_a2a/rag/guides/*.md`, 8 files, 46 chunks). Written for this
  sample: baggage, changes and cancellations, check-in and boarding, documents and visas,
  hotels, booking and payments, special assistance, delays/insurance/health. The policies
  match what the demo does (for example, cancel by confirmation code, and automatic
  compensation when the hotel fails). The figures are demo values, not any real airline's.
* **Wikivoyage** (optional, `ingest --wikivoyage`). One article for each of the 20 cities in
  the mock inventory, plus *Flying*, *Jet lag*, *Travel insurance* and *Packing list*:
  about 3,700 chunks. Wikivoyage content is © Wikivoyage contributors, licensed
  **CC BY-SA 4.0**. Every chunk keeps the article URL and the license in its metadata, and
  answers show "(Wikivoyage, CC BY-SA 4.0)" next to the source. If you redistribute the
  vector store or the text, keep the attribution and the same license.

## Commands

```powershell
python main.py ingest
```
```powershell
python main.py ingest --wikivoyage
```
```powershell
python main.py ingest --stats
```
```powershell
python main.py ask "How much luggage can I check in?"
```
```powershell
python main.py --rag-llm sonnet ask "Do I need a visa for Tokyo?"
```
```powershell
python main.py serve help --port 8003
```

* `ingest` loads the help guide. It also runs automatically the first time the help desk is
  used with an empty store. Re-running it replaces each source's chunks (no duplicates);
  `--rebuild` drops the collection first; `--titles` picks other Wikivoyage articles.
* The first run downloads the two FastEmbed models (about 70 MB) into `data/rag/models`.
* Wikivoyage rate-limits fast clients (HTTP 429). The loader waits 2 s between articles,
  retries with back-off, and skips articles that still fail. Run it again with `--titles`
  for the ones it lists.
* The embedded Qdrant store can be opened by only one process at a time. Stop
  `python main.py web` / `serve help` before running `ingest`.

## Settings

| Environment variable | Default | Meaning |
|---|---|---|
| `A2A_RAG` | `1` | `0` turns the help desk off |
| `A2A_RAG_DIR` | `<project>/data/rag` | vector store (`qdrant/`) and models (`models/`) |
| `A2A_RAG_LLM` | `auto` | `auto` (Sonnet only in `--mode claude`), `sonnet`, `extractive` |
| `A2A_RAG_MODEL` | `claude-sonnet-5-5` | the model that writes answers |
| `A2A_EMBED_MODEL` | `BAAI/bge-small-en-v1.5` | any FastEmbed text model; run `ingest --rebuild` after changing it |
| `A2A_RAG_HYBRID` | `1` | `0` = dense vectors only (needs `ingest --rebuild`) |
| `A2A_RAG_TOP_K` | `4` | chunks given to the model |

## Temporal

The help desk is called through the same `send_to_agent` activity as the booking agents,
so its calls are retried and recorded in the workflow history. The new routing is behind
`workflow.patched("help-desk-v1")`: trips started before this feature replay exactly as
before, and new trips get it. `tests/test_rag.py` runs a trip with a question through the
workflow and replays its history.

## Resources

Measured locally on Windows with the full store (help guide plus Wikivoyage, 3,787
chunks). The help desk adds about 430 MB of RAM: about 110 MB of libraries, about 210 MB
for the ONNX embedding model, and about 95 MB for the Qdrant store. That fits Hugging Face
Spaces (16 GB) and the Oracle VM. It does not fit Render's free 512 MB next to Temporal, so
`render.yaml` sets `A2A_RAG=0`. The Docker image builds the store at build time
(`RAG_WIKIVOYAGE=1` build argument; set it to 0 to bake in the help guide only).

## Not covered

* Sonnet answers were tested with a fake chat model and, for streaming, with a local stand-in
  for the Claude API; no live API call was made while building this.
* There is no relevance cut-off: weak matches still reach the model, and the prompt tells it
  to say when the sources don't answer the question.
* Embedded Qdrant is for one process. For several workers, run a Qdrant server and pass its
  URL to `QdrantClient` in `rag/store.py`.
