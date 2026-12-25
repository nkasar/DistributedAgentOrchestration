# Use your own agents

The orchestration is not tied to travel. A **plan** says which agents do what, and `AgentWorkflow`
runs it with any agents that speak [A2A](https://a2a-protocol.org/latest/specification/) v1.0 over
JSON-RPC, whatever framework or language they are written in.

## Try it

This runs three agents that have nothing to do with travel (a warehouse, a payment and a shipping
agent). The first order works. In the second, shipping refuses after a person has approved the
payment, so the payment and the reservation are undone.

```powershell
pip install temporalio
```
```powershell
python main.py --quiet temporal-plan-demo
```

## A plan

A plan is a JSON file, for example [examples/order/plan.json](../examples/order/plan.json):

```json
{"input": {"item": "lamp", "count": 2, "to": "London"},
 "steps": [
   {"name": "stock", "agent": "warehouse",
    "data": {"action": "reserve", "item": "{input.item}", "count": "{input.count}"},
    "undo": {"action": "release", "id": "{result.id}"}},
   {"name": "parcel", "agent": "shipping",
    "data": {"action": "ship", "reservation": "{stock.id}", "to": "{input.to}"}}]}
```

`{stock.id}` is what the warehouse agent answered: that is how one agent's work reaches the next. It
also makes the second step wait for the first. Steps that don't wait for each other run at the same time.

| Field of a step | Meaning |
|---|---|
| `text`, `data` | The message to the agent: words, JSON, or both |
| `needs` | Steps to wait for, besides those that the message refers to |
| `undo` | The message that undoes the step. It must be safe to repeat. Without it, the step stands, and the result says so |
| `optional` | If the step fails, the others go on |
| `repeatable` | Doing it twice does no harm, for example a question |
| `timeout_seconds` | For one call, if this agent needs longer than the others |

The limits for the whole plan (`retry_seconds`, `answer_timeout_seconds` and others) are in
[plan.py](../travel_a2a/temporal/plan.py). A plan with a mistake is refused before any agent acts.

## Run it with your agents

You need a Temporal server, for example `temporal server start-dev`. List your agents in a file. Tokens
stay in environment variables, and `token_env` names the variable:

```json
{"warehouse": {"url": "https://warehouse.example"},
 "shipping": {"url": "https://shipping.example", "token_env": "SHIPPING_TOKEN"}}
```

To try it with the example, start its agents, then a worker, each in its own window:

```powershell
python -m examples.order.serve
```
```powershell
python main.py temporal-worker --agents examples/order/agents.json
```
```powershell
python main.py temporal-plan examples/order/plan.json --input item=desk --id my-order
```

This order costs more than $500, so the payment agent wants a person to agree:

```powershell
python main.py temporal-plan-status --id my-order --step payment --approve --by YOU
```

`temporal-plan-status --id my-order` shows where the plan is, and `--cancel --by YOU` stops it and undoes
what was done.

## When something fails

* **An agent is down.** It is tried again for a while. Its circuit breaker and its own queue keep it from
  holding up the other agents.
* **A step fails.** No new step begins, and what was done is undone, the latest first. What can't be undone
  at once is tried again for up to 24 hours.
* **A worker dies.** Another one goes on from the last step.
* **A reply gets lost.** That depends on the agent, see below.
* **It can't be cleared up.** The plan waits as `needs_attention`. It appears in `temporal-attention` and in
  the monitor, and `temporal-repair --trip ID` deals with it, as for a trip ([Runbook](RUNBOOK.md)).

So when a plan has ended, every step that took effect is in its results, or undone, or named in its notes, or
a person has dealt with it.

### What your agent can promise

A2A doesn't require an agent to recognize a message that arrives twice. So the agent's card decides:

| Agent | After a lost reply |
|---|---|
| Has the [`SettleMessage` extension](SAGAS.md) | It is asked what became of the message. Repeating is safe |
| Any other agent | The message is never sent twice, unless it certainly didn't arrive. A person has to find out |
| Any other agent, step marked `repeatable` | The message is simply sent again |

## Write an agent

Every agent built on this project's `A2AServer` has the extension. For an agent that acts rather than chats,
[`ActionAgent`](../travel_a2a/agents/action.py) turns plain functions into one:

```python
def reserve(data, key):          # key: the same if the message has to be processed again
    if data["item"] != "lamp":
        raise Refused("We only have lamps.")
    return db.insert_once(key, data)      # the next agents can refer to these fields

ActionAgent("Warehouse", "Reserves goods", {"reserve": reserve, "release": release},
            find=db.by_key, undoing=("release",))
```

`Question` and `NeedsApproval` stop the step until a person has answered. `find` matters: with it, work whose
report got lost is found again instead of done twice. The complete example is
[examples/order/agents.py](../examples/order/agents.py).

## Limits

* The order of the steps is fixed when the plan starts. An agent that decides what comes next needs a workflow
  of its own, as `TripWorkflow` is for the travel example.
* The hourly check for leftover bookings and the limits on tokens and cost cover trips only.
* The example agents keep their records in memory, so they forget them when they stop.
* Plans are tested with injected faults, but not in the container tests that kill whole
  machines. Those run the travel example.
