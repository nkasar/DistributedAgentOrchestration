# Durable agents (Postgres)

The Temporal engine makes the *orchestrator* durable. This makes the *agents* durable: with
`A2A_DATABASE_URL` set, the Flight, Hotel and Help Desk agents keep nothing in the process,
so any copy of an agent can continue any conversation. Without it they use the in-memory
store, as before, and need no extra packages.

## Run it

```powershell
docker compose -f deploy/postgres/docker-compose.yml up -d --wait
```
```powershell
$env:A2A_DATABASE_URL = "postgresql://travel:travel@127.0.0.1:5433/travel"
```
```powershell
python main.py web --db-file trips.db
```

The setting applies to every command that runs agents (`serve`, `chat`, `web`,
`temporal-worker`). Tables are created on first use. `--db-file` keeps Temporal's own history
too, so the whole demo survives a restart. The in-memory `TravelAgent` engine (`chat`, `demo`)
still forgets the trip itself; use a Temporal command for that.

## What is stored

| Table | Contents |
|---|---|
| `a2a_tasks` | A2A tasks with history and artifacts |
| `a2a_messages` | `messageId` → task, and whether the turn finished |
| `agent_sessions` | Brain state: slots, offers, Claude's message history |
| `bookings` | Mock airline and hotel bookings, unique per idempotency key, with the trip's ID |

## One turn

1. **Claim.** A new task and its `messageId` are inserted together. A retry finds the same task.
2. **Lock.** An advisory lock on the conversation (`contextId`), then the state is read.
   It covers the conversation, not only the task, because Claude's history is shared by all
   tasks of a conversation.
3. **Work.** A booking uses the key `{task id}:book`, never anything the model wrote.
4. **Commit.** Task, session and `messageId` are saved in one transaction, on the connection
   that holds the lock. If that connection was lost, the lock is gone and the commit fails too.

| Failure | Result |
|---|---|
| Agent dies before booking | Nothing was saved; the retry runs the turn again |
| Agent dies after booking, before the commit | The retry finds the booking by its key and reports it, without asking the model again |
| Task is canceled in that state | The unreported booking is canceled too |
| Agent hits an error after booking | It cancels the booking and reports the failure |
| The caller never gets the reply | It asks with `SettleMessage` ([SAGAS.md](SAGAS.md#unknown-is-not-failed)) |
| Same message reaches two copies | The second waits for the lock, then returns the first one's result |
| Database down, or lock busy for 5 s | A retryable JSON-RPC error; Temporal retries with backoff |

## Limits

* One booking per task. A second, different booking in the same task is refused.
* Each running turn holds one database connection, and connections are not pooled.
* The lock needs a direct connection or a session-mode pool, not PgBouncer in transaction mode.
* The bookings table stands in for a supplier, unless there is one ([REGIONS.md](REGIONS.md)). A real supplier API must accept the
  idempotency key itself.
* `ListTasks` reads all matching tasks and filters in Python.
* Nothing deletes old tasks and sessions yet.

## Tests

```powershell
$env:A2A_TEST_DATABASE_URL = "postgresql://travel:travel@127.0.0.1:5433/travel"
```
```powershell
python -m pytest -q tests/test_storage.py tests/test_durable_trip.py
```

Each test uses its own schema and drops it afterwards. Without the variable, the Postgres
tests are skipped and the same storage tests run on the in-memory store.
