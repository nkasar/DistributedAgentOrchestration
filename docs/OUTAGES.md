# Slow and dead agents

An outage should cost little, and only those who need the broken part. Four things do that:
time budgets, circuit breakers, a separate lane per agent, and limits against overload. This
page applies to the Temporal engine. What happens to the *bookings* is in [SAGAS.md](SAGAS.md).

## What it achieves

| Situation | Before | Now |
|---|---|---|
| Hotel Agent down: first trip hears it after | 31 s, more in containers | 13 to 20 s |
| The next trip hears it after | 31 s | Under 2 s |
| Hotel Agent hangs: a flight-only trip waits | As long as the hang | Under 1 s |
| Hotel Agent hangs: the first trip hears it after | Up to 30 minutes | About 50 s |

## What the traveller gets

| Down | What happens |
|---|---|
| Hotel Agent, after the flight was booked | A choice: keep the flight and wait, keep only the flight, or cancel everything. Without an answer in 30 minutes, the flight is canceled |
| Flight Agent | A short, honest message. The request is kept: "try again" goes on at the same place, and new details are added to it |
| Help Desk | A short apology. The booking goes on |
| Claude, as orchestrator | The rule-based orchestrator takes over for the rest of the trip, and says so |
| Temporal, all copies | The page stays up, or even starts, and says that nothing new can be booked. The trip is kept |
| Postgres, all copies | The same. A message sent now is refused at once and can be sent again |

**Waiting for the hotel** happens in the workflow, so it survives crashes, new runs and a closed
page. It asks the agent for its card, at most every 30 seconds, for up to two hours. When the
agent is back, the trip goes on by itself and a notice appears in the chat; it is also in the
event log. When the time is up, the flight is canceled. During the wait the traveller can change
their mind. Only a clear answer counts: "keep the flight" could mean two things, so the question
is asked again.

**Taking over from Claude** happens between two steps. What agents did in the current turn is
reported, not repeated. Claude doesn't come back into that trip, because it would not know what
happened meanwhile. New trips start with Claude again.

**The page** asks `/api/health` every 15 seconds, and every 3 seconds during an outage. A message
that got no answer has a "Send again" button; it uses the same ID, so it counts once. `/healthz`
only says that the web server runs, so an outage elsewhere doesn't restart it.

If another copy can take over, the page first gives it time (`A2A_TAKEOVER_SECONDS`, 25 in the compose
file), and only then reports an outage. See [FAILOVER.md](FAILOVER.md).

## Time budgets

| Call | One attempt | With all retries |
|---|---|---|
| Message to the Flight or Hotel Agent | 15 s (240 s if Claude powers the agents) | Twice that plus 15 s |
| Question to the Help Desk | 30 s | 40 s |
| Finding out about a lost message, first tries to undo | 8 s | 15 s |
| Undoing in the background | 60 s | 24 hours |
| Claude as orchestrator | 3 min (120 s per request) | 4 min |

The HTTP request always ends before its step does, so no thread keeps waiting for an answer that
nobody wants. Pauses between attempts are partly random: trips that failed together don't come
back together.

## Circuit breakers

Each worker has one breaker per agent and one for Claude (`travel_a2a/breaker.py`).

1. After 3 failures in a row it opens. Quick failures at the same moment count as one, because a
   database that moves to its other copy makes every call of that moment fail. Earlier tries of the same call on another worker count
   too. Calls are refused at once, for 10 seconds.
2. Then the worker asks for the agent's card, in the background, every 10 seconds. While that
   fails, travellers still get their answer at once: nobody waits for a test.
3. When the agent answers, one real call goes through. If it works, the breaker closes; if not,
   it opens again. Claude has no such check, so there a real call follows step 1 directly.
   If the agent has already worked for another worker, the breaker closes without a test. Before, one
   of two travellers who came at the same time was refused although the agent was back.

Details that matter:

* A refused **first** attempt was certainly not sent. The traveller hears "I did not send your
  request" and nothing has to be settled later.
* A call that has already been **sent** waits for one test call, because its outcome is unknown.
* **Rollbacks** in the background are never dropped. They wait until the breaker lets them through.
* An answer is not a failure, even if it is "no" or "busy". Mistakes in our own request to
  Claude (4xx) don't count either.
* A new worker asks every agent for its card before it takes work. Otherwise its first call would
  take two round trips in the time for one, and a slow agent would look like a dead one.
* The state is in the worker, not in the workflow, so replays stay correct. The workers tell
  each other through the table `agent_breakers`, within a second. Without the database, each
  decides alone.

## A lane for each agent

Each agent, and Claude, has its own task queue (`travel-a2a-hotel`, …) and thread pool: 16 calls
at the same time per worker. A hanging agent can fill only its own. Trips themselves run on
the main queue, which also serves trips from before the lanes.

## Limits against overload

| What | Limit | Beyond it |
|---|---|---|
| Calls that one copy of an agent handles at the same time | 16 | "Busy" (HTTP 503) at once; the worker tries again |
| Waiting for another request in the same conversation | 5 s | "Busy" |
| Database connections per store | 40, and Postgres allows 300 | Wait 5 s, then a retryable error |
| Containers | 512 MB and 1 CPU; more for the Help Desk and Temporal | Slower, or restarted |

## Settings

| Variable | Default | Where |
|---|---|---|
| `A2A_HOLD_SECONDS` | 7200 | Web; fixed when a trip starts. How long a flight waits for the hotel agent; 0 = cancel at once, without a question |
| `A2A_CALL_TIMEOUT_SECONDS` | 0 = 15, or 240 with Claude | Web; fixed when a trip starts |
| `A2A_MODEL_TIMEOUT_SECONDS` | 120 | Worker, agents |
| `A2A_BREAKER_FAILURES`, `A2A_BREAKER_SECONDS` | 3, 10 | Worker, agents. 0 failures = no breaker |
| `A2A_MAX_CALLS` | 16 | Agents; 0 = no limit |

If real suppliers are slow, raise the call timeout first: a healthy agent that needs longer than
its budget looks like a dead one.

## Limits

* The notice only appears on the page. A traveller who has closed it isn't told by email or phone.
* A flight that is kept while waiting is a real booking. If a supplier charges for canceling, the
  wait should be shorter than its free cancellation period.
* If Claude powers the Flight or Hotel Agent itself, there is no stand-in: that agent is down.
* If no worker runs, the page's banner stays off, because Temporal itself is fine. Messages
  wait for a worker.
* A trip that began before this version gets 15 s per call, even if Claude powers the agents.
* There is no limit on new trips.
* All agents share one Postgres, so a slow database still slows down everything.

## Tests

`tests/test_breaker.py` tests the breaker with a clock of its own. `tests/test_outages.py` lets
22 trips hang on a hotel agent and times flight-only trips meanwhile. The failover test
`test_a_hanging_hotel_agent_costs_only_those_who_need_it` freezes both hotel containers.

`tests/test_degradation.py` and the eval cases `outage_*` check what the traveller gets, with one
case or more per row of the table. `tests/failover/test_alerts.py` puts a proxy in front of the hotel
agents that slows them down, loses their answers or cuts the network ([MONITORING.md](MONITORING.md#tests)). The failover tests let a trip wait through a real outage, and
stop Temporal and Postgres under the page.
