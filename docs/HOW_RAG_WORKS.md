# How RAG works: embeddings, the vector store and retrieval

This guide explains retrieval-augmented generation (RAG) from first principles, using
this project's Help Desk Agent as the running example. Every number below comes from
running the project's own pipeline on the question **"How much luggage can I check in?"**
against its vector store (help guide plus Wikivoyage, 3,787 chunks).

For the implementation reference (files, settings, commands), see [RAG.md](RAG.md).

---

## 1. The problem RAG solves

A language model such as Claude knows a lot about the world, but it doesn't know:

* **your private facts**: this travel service's baggage allowance, cancellation fees,
  confirmation-code format;
* **facts newer than its training**;
* **where an answer came from**, so it can't cite a source you can check.

You could paste all your documents into every prompt, but the knowledge base here is
about 3,800 chunks, roughly 3.5 million characters. That's too slow and too expensive per
question, and most of it is irrelevant to any one question.

RAG does the obvious thing: **find the few passages that matter, and give only those to
the model.**

> **R**etrieval: find the relevant passages.
> **A**ugmented: add them to the prompt.
> **G**eneration: the model writes an answer from them.

## 2. Two phases

RAG has an **indexing** phase that runs ahead of time, and a **query** phase that runs on
every question.

```mermaid
flowchart LR
    subgraph Indexing["Indexing (once, python main.py ingest)"]
        direction LR
        A[Documents<br/>help guide, Wikivoyage] --> B[Split into<br/>chunks]
        B --> C[Embed each chunk<br/>-> vectors]
        C --> D[(Vector store<br/>Qdrant)]
    end
    subgraph Query["Query (every question)"]
        direction LR
        Q[Question] --> E[Embed the question<br/>-> vector]
        E --> F[Find the nearest<br/>chunk vectors]
        D --> F
        F --> G[Prompt = rules +<br/>top chunks + question]
        G --> H[LLM writes the answer<br/>with citations]
    end
```

The key idea that links the two phases: **the question and the chunks are turned into
vectors by the same model, so "similar meaning" becomes "nearby points".**

---

## 3. Indexing, step 1: load documents

A loader turns raw sources into LangChain `Document`s. A `Document` has two parts: the
**text** (`page_content`) and **metadata** (where it came from).

| Source | Loader | Result |
|---|---|---|
| `travel_a2a/rag/guides/*.md` | `load_help_guides()`, split at each `#` / `##` heading | 46 sections |
| Wikivoyage articles | `WikivoyageLoader`, MediaWiki API, split at `== Heading ==` | one Document per section |

Metadata matters more than it looks. It is how the answer can cite "Baggage allowance >
Checked baggage", how the agent can search *only* the help guide, and how re-ingesting a
source replaces its old chunks.

## 4. Indexing, step 2: split into chunks

Documents are cut into **chunks** that are big enough to hold a complete thought and
small enough to be specific.

* **Why not whole documents?** A whole article about Paris yields one vector that is a
  blurry average of hundreds of topics. A question about the Métro would match it only
  weakly, and if it did match, the prompt would fill up with text about restaurants.
* **Why not single sentences?** "They cost 60 USD each." means nothing without the
  sentence before it.

This project uses `RecursiveCharacterTextSplitter` with **1,000 characters** per chunk
and **150 characters of overlap**. It splits at paragraph breaks first, then sentences,
then words, so cuts fall at natural boundaries. The overlap means a sentence that straddles
a cut appears whole in at least one chunk.

One more trick: every chunk starts with a **"Title > Section"** line, so even a fragment
from the middle of a section says what it's about. Here is a real chunk:

```
Baggage allowance > Checked baggage
## Checked baggage
| Cabin | Included checked bags | Weight per bag |
|---|---|---|
| Economy | 1 | 23 kg (50 lb) |
...
Extra bags cost 60 USD each per flight when added before check-in, and 90 USD at the airport...
```

with metadata:

```json
{"source": "help-guide", "source_id": "guide:baggage", "title": "Baggage allowance",
 "section": "Checked baggage", "url": "travel_a2a/rag/guides/baggage.md", "chunk": 2}
```

---

## 5. Indexing, step 3: embeddings (turning meaning into numbers)

### What an embedding is

An **embedding model** reads a piece of text and outputs a fixed-length list of numbers:
a **vector**. This project uses `BAAI/bge-small-en-v1.5`, which outputs **384 numbers**
for any text, whether it's one word or a page. Our question becomes:

```
"How much luggage can I check in?"
  -> [0.0118, -0.0695, 0.0099, -0.0715, -0.0059, 0.0589, ... 378 more]
```

No single number means anything you can name. What matters is the **geometry**. The model
was trained on huge numbers of text pairs so that texts with similar meaning end up close
together in this 384-dimensional space, and unrelated texts end up far apart. "Luggage" and
"baggage" share no letters but land near each other. That is something keyword search can
never do.

### Measuring "close": cosine similarity

The vectors are normalised to length 1 (the norm of our question vector is 1.0), so
closeness is measured by the angle between them: **cosine similarity**. The scale runs
from 1 (same direction, same meaning) through 0 (unrelated) down to -1 (opposite).

Real scores for our question against three sentences:

| Sentence | Cosine similarity |
|---|---|
| "Economy includes one checked bag of 23 kg (50 lb); extra bags cost 60 USD." | **0.595** |
| "Standard hotel check-in is from 3 pm and check-out is by 11 am local time." | 0.588 |
| "The Louvre, the Eiffel Tower and Montmartre are the sights everyone should see in Paris." | 0.411 |

Two lessons are in this table:

1. The baggage sentence wins even though the question says "luggage", not "baggage":
   meaning, not spelling.
2. The hotel sentence comes a very close second, because both contain "check in". Small
   embedding models are easily swayed by shared phrases. Real systems therefore add
   keyword search, filters and good prompts, rather than trusting one score.

### Queries and passages are embedded slightly differently

Questions are short and passages are long. `bge` models are trained with a different
instruction prefix for each, so `embed_query()` and `embed_documents()` aren't the same
call. FastEmbed applies the right prefix; see `rag/embeddings.py`.

### Why not use Claude for this?

Claude generates text; it doesn't output embedding vectors, and the Anthropic API has no
embeddings endpoint. So an open-source model running locally on the CPU (free, about 70 MB
download) makes the vectors, and Claude Sonnet is used only for the final answer. Any
LangChain `Embeddings` class can be swapped in, for example a hosted service like Voyage
AI. **Rule: the index and the questions must use the same embedding model.** Change the
model and you must re-embed everything (`ingest --rebuild`).

### A second kind of vector: sparse (keyword) vectors

The project also stores a **sparse BM25 vector** for each chunk: classic keyword scoring.
Instead of 384 dense numbers, it is a short list of *(word id, weight)* pairs for just the
words that appear in the text. Our question reduces to **3 terms** after stop-word removal
and stemming. The baggage sentence has 13 terms, and the full "Checked baggage" chunk has
41. BM25 weights rare words more heavily (IDF, inverse document frequency): "ESTA" is a
strong signal, while "the" carries no information.

| | Dense vector (embedding) | Sparse vector (BM25) |
|---|---|---|
| Finds | paraphrases: luggage ≈ baggage | exact words, codes, names: "ESTA", "FL6133B2" |
| Misses | rare exact tokens it has never seen | synonyms |
| Size | 384 floats, always | a few non-zero entries |

Using both is called **hybrid search**.

---

## 6. Indexing, step 4: the vector store

A **vector store** is a database built to answer one question fast: *"which stored vectors
are nearest to this one?"* This project uses **Qdrant**, an open-source vector database,
in embedded mode: it runs inside the Python process and saves to `data/rag/qdrant/`, with
no server to install.

Data lives in a **collection** (`travel_help`) of **points**. One real point, the
"Checked baggage" chunk:

```
id:      59358d5b-b2d0-5409-b1e2-9dfb87655502   (uuid5 of "guide:baggage#2": same chunk -> same id)
vectors: dense  -> 384 floats         (cosine distance)
         sparse -> 41 (index, weight) pairs  (BM25 with IDF)
payload: page_content -> the chunk text
         metadata     -> source, source_id, title, section, category, url, license, chunk
```

Three design points:

* **The text is stored next to the vectors.** A search returns the text directly, ready
  for the prompt.
* **Deterministic ids.** The id is derived from source + chunk number, so re-ingesting
  overwrites instead of duplicating. The ingest step also deletes a source's old chunks
  first, so a shorter new version leaves no stale leftovers.
* **Payload filters.** A search can be restricted, for example to
  `metadata.source = "help-guide"`, which the Help Desk Agent uses (section 7.3).

**How search scales.** Embedded mode compares the query with every stored vector, which
takes milliseconds for a few thousand chunks. A Qdrant server builds an **HNSW** graph
index, which finds approximate nearest neighbours among millions of vectors without
comparing every one. That's the "approximate nearest neighbour" (ANN) idea behind all
vector databases.

---

## 7. Query time

### 7.1 Retrieve: dense, sparse and hybrid

The same question, three ways, against the real store (top 4):

**Dense only** (meaning), cosine scores:

| Score | Chunk |
|---|---|
| 0.750 | Baggage allowance > Checked baggage |
| 0.746 | Packing list > Buy: Luggage allowance considerations *(Wikivoyage)* |
| 0.741 | Baggage allowance > Carry-on baggage |
| 0.738 | Packing list > Understand: Getting started *(Wikivoyage)* |

**Sparse only** (keywords), BM25 scores:

| Score | Chunk |
|---|---|
| 14.50 | Packing list > Wear *(Wikivoyage)* |
| 12.53 | Hotels and stays > Check-in and check-out times |
| 12.48 | Travel insurance > Common exclusions *(Wikivoyage)* |
| 11.06 | Packing list > Buy: Luggage allowance considerations *(Wikivoyage)* |

Dense search gets the intent right. Keyword search latches onto the literal words
"luggage" and "check" and ranks a hotel check-in passage second.

**Hybrid** combines the two lists with **reciprocal rank fusion (RRF)**. Scores on
different scales (0.75 vs 14.5) can't be added, so RRF ignores the scores and uses only
the *positions*. Each list gives a chunk 1 / (position + 1) points:

| Chunk | Dense position | Sparse position | RRF score |
|---|---|---|---|
| Packing list > Luggage allowance considerations | 2nd → 1/3 | 4th → 1/5 | **0.533** |
| Baggage allowance > Checked baggage | 1st → 1/2 | – | 0.500 |
| Packing list > Wear | – | 1st → 1/2 | 0.500 |
| Hotels and stays > Check-in and check-out times | – | 2nd → 1/3 | 0.333 |

A chunk that both methods like moderately can beat one that a single method loves. Here
that put a general Wikivoyage packing tip above *our* baggage policy.

### 7.2 Why the agent doesn't just take the hybrid top 4

The point of this help desk is to answer with this service's own policies, so the Help
Desk Agent adds a business rule on top of the similarity search:

* **Policy questions** search the help guide first: the top 3 from the help guide, plus
  1 Wikivoyage chunk as a backup.
* **Destination questions** ("what to see", "get around", a city name) do the reverse.

With the help-guide filter the same question returns: **Checked baggage**, Check-in and
check-out times, Carry-on baggage. The right answer is now at the top.

This is the most important practical lesson of RAG: **retrieval quality decides answer
quality**, and it usually takes domain rules (filters, source priorities, metadata), not
just a better similarity score.

### 7.3 Use context to improve the query

Before searching, the agent rewrites the query when it can:

* "What should I see **there**?" becomes "... (Paris)". The Travel Agent sends the booked
  destination along as A2A data.
* "**And** in business class?" is joined to the previous question, because on its own it
  matches nothing useful.

### 7.4 Augment: build the prompt

The retrieved chunks are numbered and placed in the prompt, together with rules:

```
SYSTEM: You are the Help Desk Agent ... Answer using ONLY the numbered sources.
        Cite every fact like [1]. If the sources don't answer the question, say so.
        Never invent policies, prices or rules. Keep it short.

(earlier questions and answers in this conversation, if any)

USER:   Sources:
        [1] Baggage allowance > Checked baggage (help guide)
        Baggage allowance > Checked baggage
        | Economy | 1 | 23 kg (50 lb) | ... Extra bags cost 60 USD ...
        [2] Hotels and stays > Check-in and check-out times (help guide)
        ...
        Trip details: destination=Tokyo, depart_date=2027-03-03
        Question: How much luggage can I check in?
```

This is **grounding**: the model is told to act like a careful reader of these sources,
not a know-it-all. The rules "only the sources", "cite" and "say when you don't know" are
what keep RAG answers trustworthy.

### 7.5 Generate: the answer

The prompt goes through a LangChain chain, `prompt | ChatAnthropic(claude-sonnet-5-5) |
StrOutputParser()`, and Sonnet returns something like:

> In economy you can check one bag of up to 23 kg (50 lb); premium and business include
> two [1]. Extra bags cost 60 USD each if added before check-in [1].

The `[1]` maps back to the metadata of chunk 1, so the user sees which section the answer
came from. That is the practical value of RAG: the answer is **checkable**.

Without an API key, the agent uses **extractive** mode instead: it quotes the most
relevant passages rather than having a model rewrite them. It is free and safe, but less
fluent.

---

## 8. The whole flow in this project

```mermaid
sequenceDiagram
    actor User
    participant T as Travel Agent
    participant D as Help Desk Agent
    participant E as Embedding model (local)
    participant Q as Qdrant
    participant S as Claude Sonnet
    User->>T: "How much luggage can I check in?"
    T->>D: A2A SendMessage (question + trip details)
    D->>E: embed the question (dense + BM25)
    E-->>D: query vectors
    D->>Q: hybrid search, help guide first
    Q-->>D: top chunks (text + metadata)
    D->>S: rules + numbered chunks + question
    S-->>D: answer with [1] citations
    D-->>T: Task completed: answer + sources
    T-->>User: answer + "Sources: [1] Baggage allowance > Checked baggage"
```

## 9. Where RAG goes wrong, and the knobs to fix it

| Symptom | Likely cause | Knob |
|---|---|---|
| Right document exists but isn't found | chunk too big (blurry vector) or too small (no context); synonym missed | chunk size and overlap; hybrid search; better embedding model |
| Wrong but similar passage wins (hotel "check-in" vs baggage) | shared surface words | source filters and priorities; query rewriting; a re-ranker model |
| Answer mixes in general web advice | retrieval returned general text over your policy | metadata filter or priority (section 7.2) |
| Model states something not in the sources | weak grounding | stricter prompt; require citations; lower temperature; check citations in code |
| Answers out of date | index not refreshed | re-run `ingest` when the documents change (ids make this safe) |
| Follow-up questions fail ("and in business?") | query lacks context | conversation-aware query rewriting (section 7.3) |
| Too slow or expensive | too many or too long chunks in the prompt | lower `top_k`, smaller chunks |

To improve a RAG system you need a way to measure it: collect real questions with known
correct sources, then check that retrieval returns those sources (hit rate) and that answers
cite them, before and after each change.

## 10. Glossary

| Term | Meaning |
|---|---|
| **Chunk** | A piece of a document small enough to embed and retrieve on its own |
| **Embedding** | A list of numbers that represents the meaning of a text |
| **Dense vector** | An embedding with a value in every dimension (384 here) |
| **Sparse vector** | A keyword vector with values only for the words present (BM25) |
| **Cosine similarity** | Closeness of two vectors by angle: 1 = same meaning, 0 = unrelated |
| **Vector store / database** | Stores vectors plus text and metadata; finds the nearest vectors fast |
| **Collection / point / payload** | Qdrant's table, row, and the row's stored data |
| **ANN / HNSW** | Approximate nearest-neighbour search and the graph index that makes it fast at scale |
| **Hybrid search** | Dense and sparse search combined |
| **RRF** | Reciprocal rank fusion: merges result lists by position, not score |
| **Top-k** | How many chunks are retrieved (4 here) |
| **Grounding** | Making the model answer from given sources, not from memory |
| **Citation** | A reference such as [1] that maps a claim back to a retrieved chunk |

## 11. Try it yourself

```powershell
python main.py ingest --stats
```
```powershell
python main.py ask "How much luggage can I check in?"
```
```powershell
python main.py ask "Is my power bank allowed in checked baggage?"
```
```powershell
python main.py ask "What should I see in Tokyo?"
```

Then try a question the guide can't answer, such as "Can I take a kayak?", and look at
which chunks come back and why. Watching retrieval fail is the fastest way to understand
it.
