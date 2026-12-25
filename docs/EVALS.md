# Offline evals

The evals replay saved conversations through the real workflow, activities and agents, then
score each trip. Claude's replies are scripted, so they need no API key, cost nothing and
give the same result every time.

```powershell
python -m evals
```

The first run downloads the Temporal development server, unless it is already there. After
that everything works offline. A run takes about 15 seconds.

| Command | What it does |
|---|---|
| `python -m evals --list` | Lists the cases |
| `python -m evals claude_token_limit --verbose` | Runs one case and shows its path and replies |
| `python -m evals --json results.json` | Also writes the full results to a file |

The exit code is 1 if a case fails. `python -m pytest tests/test_evals.py` runs the same cases.

## What is scored

* **Outcome:** how the trip ended, which bookings the flight and hotel systems really hold,
  whether one still waits for approval, and what the traveller was told. An extra or double
  booking always fails.
* **Path:** which agents were called and in what order, how often each model was called, and
  the cost. A right result by a wasteful or forbidden route fails.

## What it doesn't tell you

The scripts replace Claude's decisions. The evals show that the *system* handles those
decisions correctly: tools, limits, approvals and rollback. They don't show whether the real
Claude makes good decisions, or whether a prompt change helps. That needs runs against the
API, which cost credits and vary from run to run.

## Cases

| Case | Checks |
|---|---|
| `rules_flight_and_hotel` | The normal trip |
| `rules_flight_only` | No hotel wanted, so the Hotel Agent is never called |
| `rules_hotel_outage_rolls_back` | The flight is canceled when the hotel fails and the traveller says so |
| `rules_cancel_trip_midway` | Canceling closes the open task and the flight |
| `rules_question_while_booking` | A Help Desk question doesn't disturb the booking |
| `rules_expensive_flight_approved` | Only a person's approval books it |
| `rules_expensive_flight_rejected` | A rejected flight is never booked |
| `rules_lost_flight_reply` | A lost reply doesn't lead to a second flight |
| `rules_lost_hotel_reply` | The hotel booked behind a lost reply is found, and the trip completes |
| `rules_price_changed` | A changed price is shown before booking |
| `claude_price_changed` | Claude can't accept a new price for the traveller |
| `claude_flight_and_hotel` | Claude leads a normal trip |
| `claude_cannot_approve_itself` | Claude tries to approve its own booking |
| `claude_continues_after_approval` | Claude goes on after the decision |
| `claude_token_limit` | No calls after the limit |
| `claude_runaway_loop` | Claude never stops calling tools |
| `claude_cancels_a_booking` | Canceling a confirmed flight by its code |
| `claude_agent_invents_a_flight` | The tool refuses a flight that no search returned |
| `claude_refuses` | The model refuses the request |
| `outage_hotel_wait` | The traveller waits, and the trip goes on by itself |
| `outage_hotel_keep_flight` | Only the flight is wanted: nothing is canceled |
| `outage_hotel_no_answer` | Without an answer, the flight is canceled |
| `outage_hotel_unclear_answer` | An unclear answer changes nothing |
| `outage_flight_request_kept` | "Try again" goes on at the same place |
| `outage_help_desk` | An apology, and the booking goes on |
| `outage_claude_rules_take_over` | The rules finish a trip that Claude began |
| `outage_claude_in_the_middle` | A booking made just before Claude went down is reported, not repeated |
| `outage_database` | Nothing is booked without the database, and once afterwards |
| `outage_temporal` | The page loads and says what is wrong |
| `parallel_search_trip` | Flights and hotels searched together, booked in order |
| `parallel_search_wrong_guess` | Early results are dropped when the date or nights change |
| `parallel_search_hotel_outage` | A failing early search doesn't disturb the flight search |
| `parallel_search_trip_canceled` | The early hotel request is closed too |

The last four use the optional [parallel search](TEMPORAL.md#parallel-hotel-search-optional).
`python -m evals.parallel_search` measures how much time it saves.

## Add a case

Add a file to `evals/cases/`. This one checks that the traveller sees Claude's answer:

```json
{
  "description": "Claude searches and shows the options.",
  "models": {
    "orchestrator": [
      {"tool": "send_to_agent", "input": {"agent": "flight", "message": "Fly from Paris to Rome on 2031-05-04 for 1 person"}},
      {"say": "${-1.reply}"}
    ]
  },
  "turns": [{"user": "Fly from Paris to Rome on 2031-05-04 for 1 person"}],
  "expect": {
    "outcome": "open",
    "replies": {"1": "Which one"},
    "path": ["flight"],
    "model_calls": {"orchestrator": 2}
  }
}
```

* `turns`: `{"user": text}`, `{"approve": true}` or `false`, `{"cancel_trip": true}`, and
  `{"change_offers": {"flight": {"CO792": 1.5}}}` (a price factor, or `null` for sold out).
  `{"break": ["hotel"]}` and `{"repair": ["hotel"]}` switch agents, or `"database"`, off and on.
  `{"wait_for": "text"}` waits for a notice that the trip sends by itself.
* `models`: scripts for `orchestrator`, `flight` and `hotel`. An agent without a script uses
  the built-in rules. A step is `say`, `tool` with `input`, or `refuse`, and can `repeat`.
* `${-1.reply}` inserts a value from the latest tool result, `${0.0.flight_id}` one from the
  first. Too many, too few or impossible model calls fail the case.
* `setup`: `approval_over_usd`, `max_tokens`, `max_cost_usd`, `down` (agents that fail),
  `help` (adds the Help Desk), `hold_seconds`, `idle_seconds`, `parallel_search` and `lost_replies`, such as
  `{"hotel": {"to": "option", "times": 2}}`. Each call is tried twice.
* `expect`: `outcome` and `path` are required. Bookings listed under `confirmed` and
  `canceled` must match exactly; leaving one out means there must be none.
* In `path`, a nested list such as `["flight", "hotel"]` holds calls that run at the same time.
* Write dates with a year far ahead, so the case doesn't expire.
