# Distributed setup (Docker Compose)

[`deploy/distributed/docker-compose.yml`](../deploy/distributed/docker-compose.yml) runs every
part of the system in its own container, and everything a trip needs twice. Any one of those
copies can be killed at any moment, and the trip continues. How that works, how to upgrade without a
break, and how to restore a backup is in [FAILOVER.md](FAILOVER.md).

```mermaid
flowchart LR
    B[Browser] --> G[gateway] --> W[web ×2]
    W -- Updates --> T[temporal ×2]
    T -- tasks --> K1[worker 1] & K2[worker 2]
    K1 & K2 -- A2A over HTTP --> F[flight ×2] & H[hotel ×2] & D[help ×2]
    F & H & D --> P[(postgres ×2<br/>bookings, trips, events)]
    T -- trip history --> P
    K1 & K2 -. live events .-> W
    W & K1 & K2 & F & H & D -. traces .-> J[jaeger]
    W & K1 & K2 -- event log --> P
    M[monitor, Prometheus,<br/>Alertmanager] -. watches .-> W & T & K1 & K2 & F & H & D & P
```

## Run it

```powershell
docker compose -f deploy/distributed/docker-compose.yml up -d --build --wait
```

Open http://localhost:8000 for the chat, http://localhost:8233 for the Temporal UI and
http://localhost:16686 for the traces. http://localhost:8090 shows alerts and what needs a person
([MONITORING.md](MONITORING.md), [RUNBOOK.md](RUNBOOK.md)). Bookings above $1000 wait for approval; the example
code is `example-approver-code` ([CONTROLS.md](CONTROLS.md)). The
first build downloads packages and the embedding model, so it takes a few minutes.

```powershell
docker compose -f deploy/distributed/docker-compose.yml down
```

`down` keeps the data. Add `-v` to delete the trips, bookings and backups too.

## How a lost container is handled

| Lost | Noticed by | What happens |
|---|---|---|
| Worker during a call | Missing heartbeats, after 15 s | Temporal gives the call to the other worker. The same `messageId` is sent again, so the agent doesn't repeat its work |
| Worker between calls | Temporal, within seconds | The other worker replays the trip's history and continues |
| Flight or Hotel Agent | Failed connection | Temporal retries. The service name resolves to the remaining copy, which reads the conversation from Postgres |
| Help Desk, web or Temporal copy | Failed connection | The other copy goes on |
| Leading Postgres | The other copy, after 10 s | It takes over with every confirmed booking. Answers wait up to about 20 s |
| Following Postgres | The leader, after 10 s | It goes on alone and logs a warning |
| Both copies of Postgres | Failed connection | The page says that nothing can be booked. The agents refuse calls, and Temporal retries |
| Every Hotel Agent | Failed connection | After 15 to 20 s the traveller is asked: wait, keep only the flight, or cancel. The next trips hear it at once ([OUTAGES.md](OUTAGES.md)) |
| Both Temporal servers | Failed connection | The page says that nothing can be booked, and goes on when Temporal is back |
| Hotel Agents that hang | 15 s without an answer | The same after about 50 s. Trips that need no hotel don't notice |

Activities that call an agent or Claude heartbeat every 3 seconds
(`temporal/activities.py`, `_in_thread`). Without that, a lost worker would be
noticed only when the whole call times out.

## Try it

Book a flight in the chat, then kill one copy of an agent and carry on:

```powershell
docker kill travel-distributed-flight-1
```

Bring it back with `docker compose -f deploy/distributed/docker-compose.yml up -d`.

## Failover tests

```powershell
$env:A2A_FAILOVER_TESTS = "1"
```
```powershell
python -m pytest -q tests/failover
```

They take about 45 minutes, start their own containers on free ports, and remove them
afterwards, so a system that is already running is not touched. Without the variable they
are skipped.

| Test | What breaks |
|---|---|
| `test_worker_killed_during_a_call` | `kill -9` of the worker that is waiting for the Flight Agent |
| `test_agent_killed_right_after_booking` | `kill -9` of the agent after it booked, before it saved the turn |
| `test_agent_loses_its_lock_connection` | The database connection that holds the lock, at that same moment |
| `test_postgres_crashes_during_a_turn` | `kill -9` of the leading Postgres at that same moment; the other copy takes over |
| `test_flight_is_rolled_back_when_every_hotel_agent_is_down` | Both Hotel Agents and the Flight Agent copy that booked, then a worker during the rollback |
| `test_a_forgotten_booking_is_found_and_canceled` | Nothing: a hotel is booked behind the trip's back, and the [bookings check](SAGAS.md#the-safety-net) finds it |
| `test_a_hanging_hotel_agent_costs_only_those_who_need_it` | Both Hotel Agents freeze: they accept connections and never answer |
| `test_a_waiting_trip_goes_on_by_itself` | Both Hotel Agents and a worker, while the traveller waits for the hotel |
| `test_the_page_stays_up_and_the_trip_goes_on` | Both copies of Temporal, then of Postgres, in the middle of a trip |
| `test_every_container_is_restarted_during_live_trips` | A restart of all 18 containers in turn, while three people book without a pause |
| `test_an_upgrade_during_live_trips` | The same with new containers from a new image: databases, Temporal, workers and web |
| `test_a_crash_of_one_copy_is_not_an_error` | `kill -9` of one Postgres (the leader), Temporal, web or help copy while people book |
| `test_a_backup_brings_trips_and_bookings_back_together` | Everything is stopped and put back to a backup |
| `test_a_failed_backup_does_not_count` | The backup can't log in: no file, and a warning |
| `test_regions_live.py` (4 tests) | A whole region, or the connection between two; then the way back ([REGIONS.md](REGIONS.md#tests)) |
| `test_alerts.py` (11 tests) | Slow agents, lost replies, cut networks, stuck trips and more. Each must raise its alert, and the runbook must repair it ([MONITORING.md](MONITORING.md#tests)) |

In the three with live trips, any error that a traveller would see fails the test.

The first four end with a completed trip, one flight and one hotel, and the interrupted turn
saved once. The fifth ends with the flight canceled, the seventh measures
who has to wait, and the other older ones end with a completed trip. To hit the exact moment every time,
the tests lock the `a2a_tasks` table: the booking goes through and the commit waits, so the
agent needs no test hooks.

## Limits

* All copies run on one computer. A second region is described in [REGIONS.md](REGIONS.md). More on this in [FAILOVER.md](FAILOVER.md#limits).
* The tokens and passwords in the compose file are examples. Set your own before anyone else
  can reach the system ([CONTROLS.md](CONTROLS.md#service-tokens-and-permissions)).
* Traffic between containers is not encrypted, and Temporal and Jaeger have no
  login. Ports are published to this computer only; keep it so.
* The web chat itself has no user login: whoever knows a trip's ID can continue it.
