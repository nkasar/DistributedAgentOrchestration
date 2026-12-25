# Monitoring: notice trouble

Earlier phases made most failures harmless. This one is about the rest: it notices what doesn't
heal by itself, tells someone, and lets them repair it ([RUNBOOK.md](RUNBOOK.md)).

```
agents, workers, web  ── /metrics ──┐
Temporal, Postgres, backups ─► monitor ─► Prometheus ── rules ──► Alertmanager ──► monitor: page, log
                                                                              └──► you: email, Slack, ...
```

| Address (this computer only) | What for |
|---|---|
| <http://localhost:8090> | **Start here.** Alerts, and trips and bookings that need a person |
| <http://localhost:9090> | Prometheus: all numbers and rules |
| <http://localhost:9093> | Alertmanager: silence an alert during planned work |

The gateway doesn't pass any of this on, so travellers can't see it.

## Numbers

Every service has a `/metrics` page. It holds no names, texts or trip IDs.

| Number | From | Meaning |
|---|---|---|
| `travel_agent_calls_total` | Worker | Calls per agent: `ok`, `rejected` (it said no), `failed` (no usable answer), `skipped` (breaker open) |
| `travel_agent_call_seconds` | Worker | How long the agent took |
| `travel_breaker_open` | Worker | 1 while the worker doesn't call the agent |
| `travel_agent_ready` | Agents | 1 if this copy can work |
| `travel_turns_total`, `travel_turn_seconds` | Web | Messages by HTTP status, and how long travellers wait |
| `travel_trips_need_person`, `travel_trips_undoing`, `travel_oldest_undo_seconds` | Monitor | Rollbacks: given up, in progress, age of the oldest |
| `travel_trips_stuck` | Monitor | Trips whose code keeps failing |
| `travel_leftover_bookings`, `travel_bookings_check_age_seconds` | Monitor | The hourly bookings check ([SAGAS.md](SAGAS.md#the-safety-net)) |
| `travel_region_copy`, `travel_region_copy_delay_seconds`, `travel_region_replaced` | Monitor | Only with two regions: whether the other one follows, how late, and whether it has taken over ([REGIONS.md](REGIONS.md)) |
| `travel_postgres_synced`, `travel_backup_age_seconds`, `travel_dependency_up` | Monitor | Second copy, backups, and whether Temporal and Postgres answer |

The monitor asks Temporal and Postgres every 10 seconds. It doesn't ask every trip: a trip that is
being undone marks itself in Temporal's list.

## Alerts

The rules are in [rules.yml](../deploy/distributed/monitoring/rules.yml). `page` means: look now.
`ticket` means: during working hours.

* They wait 1 to 2 minutes where a restart or a short hiccup looks the same as a failure.
* One cause gives one alert: while Postgres is down, the alerts that follow from it are held back.
* Each has a section with the same name in the runbook. A test checks that.
* `Watchdog` always fires. If it stops arriving, the monitor becomes `unhealthy`, because silence
  then no longer means that all is well.

## Tell a person

**Out of the box, alerts only reach the monitor's page and log.** To get them by email or chat, add
a receiver to [alertmanager.yml](../deploy/distributed/monitoring/alertmanager.yml), for example:
```yaml
receivers:
  - name: monitor
    webhook_configs: [{url: "http://monitor:8090/alerts", send_resolved: true}]
    slack_configs: [{api_url_file: /run/secrets/slack, channel: "#travel-alerts"}]
```
Then run `python roll.py alertmanager`. Everything on this page runs on the same computer as the
system. For a real service, let something outside it watch the `Watchdog`.

## Repairs

| Command | What it does |
|---|---|
| `temporal-attention` | Lists what needs a person |
| `temporal-repair --trip ID --retry` | Tries to undo the trip now |
| `temporal-repair --trip ID --close --note "…"` | Ends it: a person has dealt with its bookings |
| `temporal-repair --trip ID --stop --note "…"` | Ends a stuck trip by force. Refused if the trip works |
| `temporal-repair --booking CODE --cancel` | Cancels a booking that no trip knows. Refused if a trip knows it |
| `temporal-repair --booking CODE --keep --note "…"` | Lets it stand; the check won't report it again |
| `temporal-events --trip ID` | What happened, repairs included |

* **Recorded first.** A repair goes into the event log before anything is done. If the log is
  unavailable, nothing is done.
* A trip that has given up **stays open** until a person ends it. Trips that gave up before this
  version have ended already; what they left shows up in the bookings check.
* The name in `--by` is what the person types. Whoever can run commands in the containers can type
  any name, so give that access to few people.

## Settings

| Variable | Default | Where |
|---|---|---|
| `A2A_ROLLBACK_SECONDS` | 86400 | Web; fixed when a trip starts. How long to keep trying before a person has to look |
| `A2A_METRICS_PORT` | 0 = none; 9100 in Compose | Worker |
| `A2A_DB_PASSWORD_MONITOR` | An example | The monitor's database login. It can read the state of the replication, not bookings |

## Tests

`tests/test_repair.py` covers repairs and the monitor. `tests/failover/test_alerts.py` breaks the
real containers, waits for the alert, runs **the commands from the runbook**, and waits for the
alert to end. It covers dead and slow agents, lost replies, cut networks, stuck trips, leftover
bookings, an old backup, and the loss of each service. `rules_test.yml` checks the real waiting times.

    $env:A2A_FAILOVER_TESTS = "1"; python -m pytest -q tests/failover/test_alerts.py
