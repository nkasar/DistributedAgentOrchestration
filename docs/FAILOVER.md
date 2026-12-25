# Clean failover

Everything that a trip needs runs twice, and any one container can be stopped, replaced or lost
while people are booking. This page describes the Docker Compose system
([DISTRIBUTED.md](DISTRIBUTED.md)). What happens when *all* copies of something are down is in
[OUTAGES.md](OUTAGES.md).

```mermaid
flowchart LR
    B[Browser] --> G[gateway] --> W[web ×2]
    W --> T[temporal ×2]
    T --> K[worker ×2] --> A[flight ×2, hotel ×2, help ×2]
    T & A & W & K --> P1[(postgres<br/>leader)]
    P1 -- every commit --> P2[(postgres<br/>follower)]
    P1 -- daily --> S[(backups)]
```

## Restart or upgrade while people book

```powershell
python deploy/distributed/roll.py
```

This restarts all 18 long-running containers one after the other, in about 2.5 minutes. It goes on only
when a container works again, and with Postgres only when both copies have all data. Name services
to do only those: `roll.py web worker`.

```powershell
python deploy/distributed/roll.py --upgrade
```

This builds the new version, runs the check below, and then replaces each container.

**Would running trips survive the new code?** A worker continues a trip by replaying its history.
If changed workflow code decides differently at some point, the trip gets stuck. So the upgrade
first replays every open trip and the latest 50 finished ones with the new code, and stops before
touching anything if one fails. By hand: `python main.py temporal-replay`. If it fails, put the
change behind `workflow.patched("some-name")`, as in `temporal/workflow.py`. The histories in
`tests/histories` do the same for older versions in the normal tests.

## A clean stop

On `docker stop` a program takes no new work, finishes what is running (up to 25 seconds), and
ends. Docker allows 40 seconds before it kills.

| Service | What it does |
|---|---|
| Agents | Close the port at once, so callers find the other copy, and finish their calls |
| Workers | Take no new tasks and finish their activities |
| Web | Finishes its requests and ends the event streams; pages reconnect to the other copy |
| Gateway | The only single copy on the way in. The page repeats a message with the same ID, so it counts once |
| Postgres | Sends everything to the follower and hands over the lead |

## Alive or ready

`/healthz` says that a process runs. `/readyz` of an agent says that it can work: it reaches its
database and isn't stopping. A copy that isn't ready refuses calls *before* doing anything, and
the caller tries the next copy. The caller moves on only if nothing was done. If a connection breaks
halfway, the outcome is unknown, and [SAGAS.md](SAGAS.md) takes care of it.

The web copies stay "ready" without a database on purpose: they must be able to say what is wrong.

## Live events with two web copies

Workers send live events to every web copy. What one web copy writes itself, such as the chat, the
other one reads from the shared event log once a second. A page that moves to another copy gets the
latest 200 events again and skips the ones it has, by their IDs.

## Postgres: leader and follower

`deploy/distributed/postgres/ha.sh` runs both copies.

* **A commit counts only when both copies have it.** So the follower can take over without losing a
  confirmed booking.
* **The leader dies:** after 10 seconds the follower takes over. Answers that arrive in between take
  up to about 20 seconds; the page waits instead of reporting an outage (`A2A_TAKEOVER_SECONDS`).
* **The leader freezes and comes back:** it can't confirm anything alone, sees that the other one
  leads, and becomes the follower. Changes that nobody was told about are undone (`pg_rewind`).
* **The follower dies:** commits wait up to 10 seconds, then the leader goes on alone and logs a
  warning. From that moment the follower may **not** take over by itself, because it could miss
  bookings. It catches up when it returns.
* **One copy loses its network:** the other one leads. Before the follower takes over it must reach
  some other service (`WITNESSES` in `ha.sh`). Otherwise a follower that is cut off itself would
  take over from a healthy leader, and nobody could reach the new one. Connections to a copy that
  is cut off don't break, they hang. The containers give up on them after about 13 seconds
  (`tcp_retries2`) instead of Linux's usual 15 minutes.
* **Finding the leader:** both copies answer to the name `postgres`, but only the leader listens on
  port 5432. Clients try all addresses, so they need no setting.

```powershell
docker compose -f deploy/distributed/docker-compose.yml exec postgres-1 bash /etc/ha/ha.sh status
```

If the leader is lost for good while it was alone, a person decides. This accepts that the last
bookings may be missing; run the bookings check afterwards:

```powershell
docker compose -f deploy/distributed/docker-compose.yml exec postgres-2 bash /etc/ha/ha.sh promote --lose-data
```

A new copy gets its place only when it is complete and marked as a copy. Without that mark, Postgres
would "repair" it as a leader of its own, and its history would no longer fit.

## Temporal

Two production servers share the work and keep the trips in the same Postgres. If one is lost, the
other takes its part over. Trips and bookings are in one database server, so a takeover or a
backup always has both from the same moment.

## One database login per service

`python main.py db-setup` runs at every start and creates them.

| Login | Can reach |
|---|---|
| `flight`, `hotel`, `help` | Only their own schema, with their conversations and bookings |
| `trips` (workers, web) | Event log and breakers. Of the bookings only code, trip and state, read-only: no names |
| `temporal` | Only Temporal's two databases |

Set the passwords in `deploy/distributed/.env`: `A2A_DB_PASSWORD_FLIGHT`, `_HOTEL`, `_HELP`,
`_TRIPS`, `_TEMPORAL`, `_REPLICATION` and `_ADMIN`. Use only letters, digits, `-` and `_`. The first
five can be changed later: change the file and run `docker compose up -d`. The other two are set
when the database is created.

## Backups

One a day (`A2A_BACKUP_HOURS`), of the whole database server. Each is
checked with `pg_verifybackup` before it counts. The latest 7 are kept (`A2A_BACKUP_KEEP`).

```powershell
docker compose -f deploy/distributed/docker-compose.yml run --rm restore list
```

To restore one, stop everything first:

```powershell
docker compose -f deploy/distributed/docker-compose.yml stop
```
```powershell
docker compose -f deploy/distributed/docker-compose.yml run --rm restore restore FILE --yes
```
```powershell
docker compose -f deploy/distributed/docker-compose.yml up -d --wait
```

The data from before is kept beside it, as `before-<time>`, until you delete it. Then compare the
bookings with the trips:

```powershell
docker compose -f deploy/distributed/docker-compose.yml exec worker python main.py temporal-reconcile --report-only --min-age 0 --address temporal:7233
```

With real suppliers, bookings made after the backup still exist there. Finding those needs the
supplier's own list. With two regions the agents do that by themselves ([REGIONS.md](REGIONS.md#conflicts)).

## Measured

From several runs of the container tests on one busy computer, with three people booking without a pause. No traveller saw
an error, and nobody got a booking twice or lost one.

| What happened | Slowest answer |
|---|---|
| All 18 containers restarted in turn (70 to 77 trips meanwhile) | 7 to 17 s |
| Postgres, Temporal, workers and web upgraded (55 and 57 trips) | 11 and 17 s |
| Leading Postgres killed | 11 to 16 s |
| One Temporal server killed (9 runs) | 1 to 22 s |
| One web copy killed | 1 and 4 s |
| Leading Postgres cut off the network (one trip; before `tcp_retries2`: an error, and no booking within 110 s) | 15 s |
| One Help Desk copy killed (these trips don't ask it anything) | 2 s |

## Limits

* **One computer.** Two containers protect against a crash, not against losing the machine. For
  that there is a second region ([REGIONS.md](REGIONS.md)).
* **The referee is a shared volume.** `ha.sh` decides who leads with a file and a lock that both
  copies see. That is right on one computer only. On several, use a managed database, or Patroni
  with etcd.
* **The gateway is one copy.** If it dies, the page can't be reached until Docker has restarted it.
  Real hosting puts a load balancer with several machines there.
* **Backups are on the same computer.** Copy them elsewhere. They hold names and trips.
* **A frozen agent, web copy or Temporal server** is slower to notice than a dead one, because it
  still accepts connections. For agents the time limits in [OUTAGES.md](OUTAGES.md) apply.
* **Monitoring is one copy**, on the same computer ([MONITORING.md](MONITORING.md#tell-a-person)).
  If it stops, the system goes on, but nobody is told of trouble.
