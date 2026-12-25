# Runbook: an alert fired, what now?

One section per alert, with the same name. No knowledge of the code is needed. What the alerts are
and how they reach you is in [MONITORING.md](MONITORING.md).

Run all commands in the folder `deploy/distributed`. Replace `YOU` with your name: every repair is
recorded with it. Repairs are safe to repeat.

## Start here

1. Open <http://localhost:8090>. It lists the alerts and everything that needs a person. The same as
   a command, with the repairs that fit:
   ```
   docker compose exec worker python main.py temporal-attention
   ```
2. See what doesn't run. Everything should be `healthy` or `Up`:
   ```
   docker compose ps -a
   ```
3. **Fix the cause first**, for example a dead agent. Most trips then go on by themselves. Repair
   trips and bookings last.

If several alerts fire, begin with `DatabaseDown`, then `TemporalDown`, then `NoWorker`, then the rest.

This starts everything that is missing and leaves the rest alone. It is the first thing to try
whenever something doesn't run:
```
docker compose up -d --wait
```

## Trips

### RollbackNeedsPerson

**Means:** a trip was canceled, but a booking could not be. The system has tried for a day and has
given up. The booking still stands and may cost money. The traveller was told that a person will look.

1. Find the trip and what is left:
   ```
   docker compose exec worker python main.py temporal-attention
   ```
2. If the agent works again (no `AgentDown`), let it try again. This is always safe:
   ```
   docker compose exec worker python main.py temporal-repair --trip ID --retry --by YOU
   ```
3. If that doesn't work, cancel the booking directly with the airline or hotel, with the code from
   step 1. Then close the trip and say what you did:
   ```
   docker compose exec worker python main.py temporal-repair --trip ID --close --by YOU --note "canceled by phone, ref 123"
   ```
   Closing cancels **nothing**. It only records that you did.

**Done when** the trip is gone from the list.

### RollbackSlow

**Means:** a trip has been trying to cancel a booking for more than 15 minutes. Usually the agent is
down, so look at `AgentDown` first. Nothing is lost: it keeps trying for a day.

When the agent works again, the trip tries again within 10 minutes. To do it now:
```
docker compose exec worker python main.py temporal-repair --trip ID --retry --by YOU
```

### TripStuck

**Means:** the workflow code fails for this trip, nearly always because of a new version. Its data is
safe, and it goes on by itself as soon as the code works.

1. Find out why. The error is in the log:
   ```
   docker compose logs --since 10m worker
   ```
2. If it began with an upgrade, go back to the previous version of the code and roll it out:
   ```
   python roll.py worker web --upgrade
   ```
3. Only if the trip can never work again: end it by force, then deal with each booking it names.
   ```
   docker compose exec worker python main.py temporal-repair --trip ID --stop --by YOU --note "why"
   docker compose exec worker python main.py temporal-repair --booking CODE --cancel --by YOU
   ```

### BookingLeftOver

**Means:** the hourly check found a booking that no trip knows, and could not be sure enough to cancel
it. The list says why.

1. Read the reasons:
   ```
   docker compose exec worker python main.py temporal-attention
   ```
2. Decide for each code. Nobody wants it:
   ```
   docker compose exec worker python main.py temporal-repair --booking CODE --cancel --by YOU
   ```
   It is wanted, for example because it was made by hand:
   ```
   docker compose exec worker python main.py temporal-repair --booking CODE --keep --by YOU --note "why"
   ```
   If its trip has a problem of its own, repair the trip instead.

Both commands check the bookings again, so the alert ends within a minute.

### BookingsCheckMissing

**Means:** the hourly check has not finished for over two and a half hours. Leftovers would go unnoticed.

Run it now. If that fails, the message says why; usually a worker or an agent is down.
```
docker compose exec worker python main.py temporal-reconcile
```
If it works by hand but not every hour, restart the workers. They set up the schedule:
```
python roll.py worker
```

### TravellersGetErrors

**Means:** at least three messages in five minutes ended with an error. Usually another alert says
why; do that one first. Otherwise look at the log:
```
docker compose logs --since 10m web
```

## Agents

### AgentDown

**Means:** the flight, hotel or help agent can't be used. Travellers are told so at once. A trip that
has a flight already asks them to wait, keep the flight, or cancel. The other agents still work.

1. Start what is missing:
   ```
   docker compose up -d --wait
   ```
2. If all copies run, they may hang. Restart them one after the other (or `flight`, or `help`):
   ```
   python roll.py hotel
   ```
3. Still down? Read the log (`docker compose logs --since 10m hotel`). If it is the supplier or the
   network, wait: trips go on by themselves when it is back.

**Afterwards** look at the list from [Start here](#start-here). Trips may have given up meanwhile.

### AgentFailing

**Means:** more than one in five calls to this agent gets no usable answer. Travellers mostly don't
notice, because calls are repeated. A lost answer is never taken for a "no", so nothing is booked twice.

Look for one bad copy in the log, then restart the agent:
```
docker compose logs --since 10m hotel
python roll.py hotel
```

### AgentSlow

**Means:** one in ten calls to this agent takes 5 seconds or longer. Above 15 seconds a call counts as
failed, and soon the agent as down.

1. Is this computer busy? `docker stats --no-stream` shows it.
2. Open <http://localhost:16686>, search for slow traces, and see which step takes the time.
3. If one copy is slow, restart the agent as in `AgentFailing`. If the supplier is slow for longer,
   give it more time: set `A2A_CALL_TIMEOUT_SECONDS=30` in `.env`, then `python roll.py web --upgrade`.
   It applies to new trips.

### AgentNotReady

**Means:** a copy of this agent runs, but can't work. Nearly always it can't reach the database: see
`DatabaseDown`. If only one copy has the problem, restart the agent as in `AgentFailing`.

## Machinery

### CopyMissing

**Means:** one of two copies is gone. Travellers notice nothing, but the next failure is an outage.
```
docker compose up -d --wait
```

### NoWorker

**Means:** no trip goes on. Messages wait. Nothing is lost.
```
docker compose up -d --wait
```
If the workers stop again at once, read why: `docker compose logs --tail 50 worker`.

### NoWebServer

**Means:** nobody can use the page. Trips and rollbacks go on in the background.
```
docker compose up -d --wait
```

### TemporalDown

**Means:** nothing can be booked, and rollbacks wait. Open trips go on where they were.
```
docker compose up -d --wait
```
Temporal needs the database. If it doesn't start, see `DatabaseDown`.

### DatabaseDown

**Means:** nothing works except the page itself. Every confirmed booking is on disk.

1. ```
   docker compose up -d --wait
   ```
2. Which copy leads, and do both have everything?
   ```
   docker compose exec postgres-1 bash /etc/ha/ha.sh status
   docker compose exec postgres-2 bash /etc/ha/ha.sh status
   ```
3. If the leading copy can't start and the status says `off`, the other copy may miss the last
   bookings. It doesn't take over by itself then. Try hard to start the leader. Only if its disk is
   lost, accept the loss: `docker compose exec postgres-2 bash /etc/ha/ha.sh promote --lose-data`
4. If both copies are lost, restore a backup: [FAILOVER.md](FAILOVER.md#backups).

After 3 or 4, run the bookings check (see `BookingsCheckMissing`).

### PostgresAlone

**Means:** Postgres works, but the second copy is missing or behind. If this disk is lost now, the
newest bookings are lost. Don't restart the leading copy.
```
docker compose up -d --wait
```
The second copy catches up by itself, or copies everything again. If it keeps failing:
`docker compose logs --tail 50 postgres-1 postgres-2`.

### BackupTooOld

**Means:** no backup has worked for over a day. Make one now; if it fails, it says why (often: disk full).
```
docker compose exec backup bash /etc/ha/backup.sh now
```

### RegionCopyMissing

**Means:** the other region doesn't follow any more ([REGIONS.md](REGIONS.md)). Bookings work. But if
this region is lost now, its data is as old as the copy.
```
python deploy/geo/region.py status
```
- "NOT connected": repair the connection, or start the databases of the other region again. The copy
  catches up by itself, or copies everything again.
- "REPLACED" or "not running" after a takeover: `python deploy/geo/region.py rebuild a` (or `b`).

### RegionCopyBehind

**Means:** the other region gets the changes, but more than 30 s late. A takeover now would lose that
much of the trips' history. Bookings would still come back from the supplier. Look for a slow
connection or a busy disk there. Don't do a planned switch now.

### RegionReplaced

**Means:** another region has taken over. This one can't book or cancel anything, and its page says so.
1. If nobody ordered a takeover, find out who did: `python deploy/geo/region.py status`.
2. If it was planned, make this region the copy: `python deploy/geo/region.py rebuild a` (or `b`). Its
   old database is kept in the folder `replaced-<time>` until the next rebuild.

Don't try to put this region in charge by hand. To come back, rebuild it first and then use `switch`.

### MonitorDown

**Means:** the monitor doesn't run, so the alerts about trips, Postgres and backups can't fire.
```
docker compose up -d --wait
```

### Watchdog

Always fires, and is not shown. If it stops arriving, alerting itself is broken: the monitor turns
`unhealthy` in `docker compose ps`. Then restart both parts:
```
docker compose restart prometheus alertmanager
```

## Who did what

Every alert and every repair is in the event log, which nobody can change afterwards:
```
docker compose exec worker python main.py temporal-events --trip ID
docker compose exec monitor python main.py temporal-events --trip alerts
```
