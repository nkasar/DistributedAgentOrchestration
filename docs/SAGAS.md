# Rollback and lost replies

A trip books a flight and a hotel with two independent agents, so there is no common
transaction. The trip is a *saga* instead: every step can be undone, and in the end all parts
agree. This page says what is guaranteed on the way there. It applies to the Temporal engine;
the in-memory engine has no rollback.

## The guarantee

> When a trip has ended, every booking that stands is listed in the trip, or a person has been
> told about it.

It holds after crashes, lost replies, outages and refused cancellations. In between, a trip can
be in these states:

| State | Meaning | For how long | What the traveller sees |
|---|---|---|---|
| `open` | In progress | Until 30 idle minutes, 3 days for an approval, 7 days in all | The conversation |
| `open`, agent listed in `unanswered` | An agent didn't answer; it may or may not have booked | Until the next message, or the end of the trip | "I can't tell whether your last request went through" |
| `compensating` | The trip has ended, but something is not undone yet (`undoing` says what) | Seconds; at most 24 hours | "I'm rolling back the trip", and a message when it is done |
| `completed`, `compensated`, `canceled`, `expired` | Finished, nothing left over | For good | The result |
| `needs_attention` | Something could not be undone in 24 hours | Until a person lets it try again, or closes it ([RUNBOOK.md](RUNBOOK.md)) | "A person has to look at it" |
| `closed` | A person has dealt with what was left | For good | "A person has taken care of what was left" |

The limits are settings of a trip (`TripParams`): `idle_timeout_seconds`,
`approval_timeout_seconds`, `max_trip_seconds` and `rollback_timeout_seconds`.

## Unknown is not failed

If an agent books and its reply gets lost, the workflow only sees an error. Treating that as
"failed" would book twice, or leave a booking that nobody knows.

So the workflow remembers the message and **settles** it, before it sends that agent anything
else and before the trip ends. `SettleMessage {messageId, taskId?, contextId?}` is a small
extension of A2A, declared in the Agent Card. The agent takes the conversation's lock, which
also waits for a turn that is still running, and answers one of two things:

* **Processed:** here is the task. A booking in it is recorded in the trip. Bookings of a turn
  that crashed halfway are found too.
* **Not processed:** and it never will be. The message is blocked, so a late copy of it does
  nothing. Now it is safe to send a new request.

If a flight is already booked and the hotel's reply is lost, the workflow asks right away: a lost
reply alone is no reason to give up the flight.

"Try again" repeats the last request if it never arrived. If it did, the traveller gets its answer.

## Rollback

If the hotel agent is down, the traveller is asked first: wait, keep only the flight, or cancel
([OUTAGES.md](OUTAGES.md#what-the-traveller-gets)). A rollback then works like this:

1. The reply comes soon: each undo gets up to three quick tries, or none if the agent is known
   to be down.
2. Whatever is left goes on in the background, each part on its own, with pauses that grow from
   2 seconds to 10 minutes. A refused cancellation is tried again as well.
3. After 24 hours the trip gives up, raises an alert and stays open as `needs_attention` until a
   person deals with it. They can also step in earlier, for example right after repairing an agent.

The same steps run for a failed hotel, a canceled trip and an expired one. An agent that hits an
internal error after booking cancels that booking itself, or asks for a retry if it can't.

## Changed offers and repeated messages

* An offer is checked again at the moment of booking. If the price changed or it sold out,
  nothing is booked and the traveller chooses again. An approval counts for one price only.
  With Claude, this is enforced in code, not in the prompt.
* The web page gives every message an ID and sends it again if the connection fails. A repeated
  message gets the first reply. With the API, set `message_id` yourself.

## The safety net

Every booking stores its trip's ID. Once an hour, a Temporal schedule (`reconcile-bookings`)
compares the bookings of the last 7 days with their trips. It needs `A2A_DATABASE_URL`.

| Found | Action |
|---|---|
| The trip ended and doesn't list the booking | Canceled |
| The trip is open and doesn't know it, was stopped from outside, or doesn't exist | Reported |
| The trip ended in a rollback, but the booking still stands | Reported |
| A person closed the trip by hand, or said that the booking may stand | Left alone |
| Bookings without a trip ID, such as those from before this feature | Reported, with the first five codes |

Run it now, or only look:

```powershell
python main.py temporal-reconcile --report-only
```

| Setting | Default | Meaning |
|---|---|---|
| `A2A_RECONCILE_MINUTES` | 60 | How often; 0 = never |
| `A2A_RECONCILE_FIX` | 1 | 0 = only report |

The result is in the workflow's result in Temporal, the worker's log, and the trip's event log. What needs a person
also raises an alert ([MONITORING.md](MONITORING.md)).

## Limits

* Alerts reach only the monitor's page until you add a receiver ([MONITORING.md](MONITORING.md#tell-a-person)).
* If an agent hangs, the first traveller waits about 50 s before the rollback starts
  ([OUTAGES.md](OUTAGES.md)).
* The suppliers are made up. A real one can refuse a cancellation or charge for it, and must
  accept the idempotency key itself.
* A process that freezes for longer than its database connection lives, exactly before it
  books, can still book late. The hourly check finds that booking.

## Tests

`tests/test_sagas.py` breaks the connection to real agents: replies lost after the work was
done, agents down, cancellations refused. `tests/histories/` holds trips recorded before this
feature; replaying them proves that an upgrade doesn't break running trips.
