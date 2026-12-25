# Two regions

One region runs everything ([DISTRIBUTED.md](DISTRIBUTED.md)). The second one holds a live copy of all
data and takes over when a person says so. Here, both are groups of containers on one computer.

```
                     travellers
                         |
        door (stands for DNS or a global load balancer)
                         |
     +-------------------+- - - - - - - - - - +
     |                                        :
 REGION A, in charge                      REGION B, a copy
 gateway, web, workers, agents            (these start at the takeover)
 Temporal                                 (this, too)
 Postgres 1 + 2  --- changes, a little --> Postgres 1
     |                late
     |
 supplier (airlines and hotels; belongs to neither region, books for one region only)
```

Only one region works at a time. Two working regions would need rules for every conflict, and a
booking can't be merged. One Temporal server group works on one database anyway.

## Try it

```powershell
python deploy/geo/region.py start
```

The door is at <http://localhost:8200>. This needs about 2 GB of memory for Docker. Book a flight,
then lose region a:

```powershell
docker kill $(docker ps -q --filter label=com.docker.compose.project=travel-geo-a)
```
```powershell
python deploy/geo/region.py takeover b
```

The trip goes on at the same address. Bring region a back as the copy, and then return to it:

```powershell
python deploy/geo/region.py rebuild a
```
```powershell
python deploy/geo/region.py switch a
```

| Command | What it does |
|---|---|
| `status` | Who is in charge, and how the copy is doing |
| `takeover b` | a is lost or can't be reached. Never contacts a |
| `switch b` | Planned. Stops a, waits for its last change, takes over, makes a the copy. Loses nothing |
| `rebuild a` | Makes a the copy. Keeps its old database in a folder `replaced-<time>`, and adds the events that only a had to the event log |
| `stop` | Stops everything and keeps the data |

Every command can be repeated if it stops halfway.

## Why a person decides

From region b, "a is dead" and "the connection is cut" look the same. A computer could only decide
with a third place that sees both, as a referee. So a person gives the command, and the fence below
makes a wrong decision harmless: a stops working, but nothing is booked twice.

## The takeover, step by step

1. **Fence.** The supplier gets a new region number and from then on refuses the other region. This
   comes first and works although a can't be reached.
2. **Database.** The copy in b becomes the leader. The new number is written into it.
3. **Services.** Temporal starts on the copied history, and every trip continues at its last saved
   step. The agents take no call before they have compared their bookings with the supplier.
4. **Visitors.** Only now does the door send people to b.
5. The rest starts: monitoring, backups, the second copy of Postgres. Then the
   [bookings check](SAGAS.md#the-safety-net) runs.

## Conflicts

| Conflict | What happens |
|---|---|
| Both regions think that they are in charge | Every takeover raises the **region number**. It is in the database and at the supplier. The supplier refuses every order and cancellation with an old number or from the other region. The old region notices within about 20 s, also without an order: its agents refuse calls, and its page says that another address works now |
| Two takeovers at the same time | The number must rise, so the supplier accepts only one of them |
| The last bookings are not in the copy | The **supplier's records win**. The agents bring the missing bookings back ("recovered"). If the trip orders the same offer again, it gets that booking. If it wants another one, the recovered one is canceled first. If the trip ends without it, the bookings check cancels it |
| A cancellation is not in the copy | The booking is marked as canceled here too. If its trip still counts on it, the bookings check reports it to a person |
| An order's answer is lost | Orders are written down before they are sent, each with a key of its own. The next attempt asks the supplier under the same key |
| Both regions create the same booking code | Can't happen: the supplier makes the codes |
| Both event logs have entries that the other doesn't | They are added together. Every event has its own ID, and none is ever changed |

What can't be recovered: a trip that was started in the last moment before the loss. Its page answers
"unknown trip", and the traveller starts again. If it had booked something already, the bookings check
reports that to a person after ten minutes, because no trip knows it.

## Measured

With four to six people booking without a pause, on one busy computer (one copy of each service per
region). "Until the first booking" counts from the command.

| What happened | Data lost | Until the first booking | Bookings |
|---|---|---|---|
| Region a killed | At most 2.5 s | 36 s | None was missing |
| Only the connection cut, b goes on booking | Everything since the cut | 30 s | 17 were not in the copy; all 17 came back from the supplier |
| Planned switch | Nothing | 74 s without a booking, because a finishes its calls first | None was missing |

The targets were 5 seconds and 5 minutes. In every run, each trip had at most one flight and one hotel.
After the cut, a person had to look at the bookings of trips that only b knew. That is right: those
travellers have a confirmation, but region a has never heard of their trip.

The supplier is what makes this safe. The number of lost seconds depends on the distance: the copy is
asynchronous, so a slow connection means more to recover, but never a slower booking.

## Settings

| Variable | Where | Meaning |
|---|---|---|
| `A2A_REGION` | Agents, web, monitor, `db-setup` | This region's name. Empty: there is only one region, and none of this applies |
| `A2A_SUPPLIER_URL`, `A2A_SUPPLIER_KEY` | Flight and hotel agents | The supplier, and this region's key. Empty: the agents' own table is the truth |
| `A2A_SUPPLIER_KEYS`, `A2A_SUPPLIER_ADMIN` | The made-up supplier | The key of each region, and the password of the account's owner |
| `A2A_GEO`, `A2A_GEO_PORTS` | `region.py` | Another name and other ports (`83` instead of `82`), for a second pair |

The keys and passwords in the files are examples. Set `A2A_SUPPLIER_KEY_A`, `A2A_SUPPLIER_KEY_B` and
`A2A_SUPPLIER_ADMIN` before anyone else can reach this.

## Tests

`tests/test_regions.py` checks the supplier, the number and the comparison without containers. With
containers, `tests/failover/test_regions_live.py` lets people book without a pause and

1. kills region a, and b takes over,
2. brings a back with its old data: it must change nothing, and is then rebuilt,
3. cuts only the connection while b goes on booking, and a takes over,
4. switches back as planned, which must lose nothing.

After each one, every trip has at most one flight and one hotel, and the trips, our tables and the
supplier agree.

## Limits

* **Both regions are on one computer.** This shows the logic, not the distance. Real regions need
  encrypted connections between the databases. Here only a password protects them.
* **The supplier is made up.** Real ones have no region numbers. There, step 1 is to exchange the API key
  at the supplier, and that must work without region a. Suppliers without idempotency keys or without
  a list of bookings need a check by hand after a takeover.
* **The copy holds names and trips.** The second region must be a place where that data may be.
* **During a takeover there is only one copy**, until the other region is rebuilt. The alert
  `RegionCopyMissing` says so ([RUNBOOK.md](RUNBOOK.md#regioncopymissing)).
* **Nobody watches region a from outside.** Its own alerts die with it. Let a service elsewhere check
  the door's address.
* **DNS is slower than this door.** With real DNS, some visitors go to the old address for minutes.
  Its page tells them so, if it still runs.
* **The supplier and the door are one copy each**, because they stand for things that others run.
