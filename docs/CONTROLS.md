# Controls: access, approvals, limits, log and traces

These controls decide who may do what, stop a trip that costs too much, ask a person before
an expensive booking, and record what happened. The
[distributed setup](DISTRIBUTED.md) has all of them switched on.

| Control | Switched on by | Without it |
|---|---|---|
| Service tokens and permissions | `A2A_AUTH_TOKENS` | Every caller may do everything |
| Approval of expensive bookings | `A2A_APPROVAL_OVER_USD` | Nothing needs approval |
| Limits per trip | On by default | |
| Event log | `A2A_DATABASE_URL` | Events are kept in the web server's memory |
| Traces | `OTEL_EXPORTER_OTLP_ENDPOINT` | No traces |

## Service tokens and permissions

An agent accepts only callers with a known bearer token, and each token has its own
permissions:

```
A2A_AUTH_TOKENS=worker:<secret>:book+cancel+approve,reports:<secret>:
```

| Permission | Allows |
|---|---|
| *(none)* | Asking questions, searching, reading tasks |
| `book` | Making bookings |
| `cancel` | Canceling bookings and tasks |
| `approve` | Passing on a person's decision |

The check is in the code that books or cancels, so no prompt can talk an agent past it. The
worker sends `A2A_FLIGHT_TOKEN`, `A2A_HOTEL_TOKEN` and `A2A_HELP_TOKEN`, one per agent, and
never sends a token to another host. The Agent Card stays public and says that a token is
needed. A refused token is not retried.

`A2A_EVENTS_TOKEN` protects the web app's `/internal/events`. Set the same value for the web
app and the workers.

Secrets need at least 16 characters. Create one with:

```powershell
python -c "import secrets; print(secrets.token_urlsafe(32))"
```

For Docker Compose, put them in `deploy/distributed/.env` (ignored by Git). Without that file
the example values in the compose file are used, which is fine only on your own computer.

```
A2A_FLIGHT_TOKEN=...
A2A_HOTEL_TOKEN=...
A2A_HELP_TOKEN=...
A2A_EVENTS_TOKEN=...
A2A_APPROVER_CODE=...
```

The database passwords are in [FAILOVER.md](FAILOVER.md#one-database-login-per-service).

## Approval of expensive bookings

A booking whose total price is above `A2A_APPROVAL_OVER_USD` (1000 in the compose file)
waits for a person.

```mermaid
sequenceDiagram
    participant T as Traveller
    participant W as TripWorkflow
    participant F as Flight Agent
    participant P as Approver
    T->>W: "Ada Lovelace"
    W->>F: SendMessage
    F-->>W: INPUT_REQUIRED + approval_required
    W-->>T: "A person has to approve it first"
    Note over W: waits up to 3 days
    P->>W: approve, with their own code
    W->>F: decide_booking
    F-->>W: COMPLETED + booking
    Note over W: goes on with the hotel
```

* The agent saves the exact offer and name, and books exactly that. No model is involved
  after the decision.
* The traveller can't approve by writing "approved" in the chat, and Claude can't either: its
  tool refuses the action.
* After a rejection nothing is booked, and the traveller can choose another option.
* If nobody decides within `A2A_APPROVAL_TIMEOUT_SECONDS` (3 days), the trip expires.

Decide in the web chat with an approver code (`A2A_APPROVERS=name:<secret>:`), or on the
command line:

```powershell
python main.py temporal-approve <trip-id> --by "Your Name"
```

Add `--reject` to refuse. The command line trusts the name you give, because anyone who can
reach Temporal can already control every trip.

Approvals need the Temporal engine. Leave the limit off for the in-memory `chat` and `demo`
commands, which have nobody to ask.

## Limits per trip

| Variable | Default | At the limit |
|---|---|---|
| `A2A_MAX_TRIP_TOKENS` | 1,000,000 | No more agent or model calls. The traveller is told, and can still cancel |
| `A2A_MAX_TRIP_COST_USD` | 5 | Same |
| `A2A_MAX_TRIP_SECONDS` | 7 days | The trip expires, and a flight without its hotel is canceled |

`0` switches a limit off. The limits are fixed when the trip starts, and count the
orchestrator, the specialists and the Help Desk together. They are checked before every
message and every orchestrator call, so a trip can go over by one step. Calls that failed
and were retried are not counted.

Costs come from the price list in [`usage.py`](../travel_a2a/usage.py). Update it when prices
change. An unknown model is counted at the highest price.

## Event log

Every chat message, agent call, model call and decision is appended to the `trip_events`
table. A trigger refuses changes and deletions. The web page reads it, so the
conversation is complete after the web server restarts. Repairs by a person and alerts are in it
too ([MONITORING.md](MONITORING.md#repairs)); `python main.py temporal-events --trip ID` prints it.

```sql
SELECT created_at, type, body FROM trip_events WHERE trip_id = 'web-...' ORDER BY id;
```

* The log contains names and messages. Treat it as personal data and decide how long to keep
  it. To delete old entries, the table's owner has to disable the trigger.
* A trip never fails because the log is unavailable. Events are dropped then, with a warning,
  so it is not a legally complete record. Repairs are the exception: no record, no repair.
* If the web server dies during a turn, that turn's final reply is missing from the log. It
  is in Temporal's history.

## Traces

All spans of a trip share one trace across the web app, workers and agents, even
if the trip takes days. The trace ID is calculated from the trip ID. `GET /api/trips/{id}`
returns it, and the web page shows it when you point at the trip's status.

With the distributed setup running, open
[Jaeger](http://localhost:16686) and paste the trace ID. Jaeger keeps traces in memory only.

Spans contain IDs, states, tokens and cost, but no names or messages.

## Tests

`tests/test_controls.py` covers the parts, `tests/test_trip_controls.py` whole trips. The
[offline evals](EVALS.md) check the same rules in full conversations.
