# Developer guide: GPU Job Broker

This guide is for a developer who has never seen the project. Read it
top to bottom once; afterwards use it as a reference. By the end you
should know what every module does, how a job moves through the system,
why the main decisions were made, and how to test everything, both
with the automated tests and by hand.

Short version of the README is in [`../README.md`](../README.md). The
reasons behind each decision are in [`decisions.md`](decisions.md), and
what the trace replay shows is in [`analysis.md`](analysis.md).

---

## Contents

1. [What the system does](#1-what-the-system-does)
2. [Words used in this guide](#2-words-used-in-this-guide)
3. [Setting up](#3-setting-up)
4. [Architecture](#4-architecture)
5. [Life of a job and a node](#5-life-of-a-job-and-a-node)
6. [Module by module](#6-module-by-module)
7. [Settings you can change](#7-settings-you-can-change)
8. [Testing: the automated tests](#8-testing-the-automated-tests)
9. [Testing by hand](#9-testing-by-hand)
10. [Debugging tips and pitfalls](#10-debugging-tips-and-pitfalls)
11. [How to extend it](#11-how-to-extend-it)
12. [Known limitations](#12-known-limitations)

---

## 1. What the system does

Several machine-learning teams need GPUs to run jobs. GPUs come on
rented cloud machines ("nodes") that cost money every second they
exist, even when idle, and take minutes to start. The **Job Broker** is
one shared service between the teams and the cloud:

1. A team **submits a job**: "4 GPUs, about 60 minutes, high priority".
2. The broker **queues** it and **places** it on a node of that team
   with enough free GPUs, or **launches** a new node if none fits.
3. When a node has had no job for a while, the broker **terminates** it
   so it stops costing money.
4. The broker **reports cost per team**, including what was spent on
   idle machines.

Everything is **simulated**: there is no real cloud and no real job.
A fake provider behaves like a cloud (slow boots, failures, a node
limit), and a simulated clock moves time forward instantly, so a full
week of traffic replays in about two seconds.

Four groups care about this service, and they want different things:

| Who | Wants | How the design answers |
|---|---|---|
| Security | One team's data never on a machine with another team's job | A node belongs to exactly one team. Hard rule. |
| ML engineers | Jobs start within 10 minutes | Reuse warm nodes, share a team's node, fair share between teams |
| Finance | Less idle cost, and to know who is accountable | Idle reaper, cheapest node that fits, idle cost per team |
| Platform team | Not to be paged every week | Backoff on failures, restart safety, idempotent submit |

---

## 2. Words used in this guide

| Word | Meaning |
|---|---|
| **Job** | One unit of work from a team: GPUs needed (1, 2, 4 or 8), an estimated duration, a priority. |
| **Node** | One rented machine: `gpu-s` (1 GPU, $1.00/h), `gpu-m` (4 GPUs, $4.50/h), `gpu-l` (8 GPUs, $8.50/h). |
| **Provider** | The cloud that rents nodes. Here: `FakeProvider`. |
| **Simulated time** | A number of seconds since the start of the simulation. Only moves when someone advances the clock. |
| **Event** | Something that will happen at a simulated time, e.g. "node n-0002 is ready at 1314 s". |
| **Pass** | One run of the scheduler over the whole queue (`Broker.schedule()`). |
| **Idle** | A ready node with no running job. Still billed. |
| **Reaper** | The part that terminates nodes idle for longer than N minutes. |
| **Idempotency key** | A client-chosen string sent with a submit. Same key again returns the first job instead of creating a new one. |
| **Fair share** | The scheduling policy: the team with the fewest GPUs in use goes next. |
| **Backfill** | Skipping a job that cannot be placed so that jobs behind it can still run. |
| **Busy cost / idle cost** | The part of a node's bill used by jobs, and the rest (boot, empty time, unused GPUs). |

---

## 3. Setting up

Requirements: **Python 3.10+**. For the dashboard: **Node `^20.19`,
`^22.12` or `24+`** (the dashboard uses Angular 21).

```bash
cd gpu-job-broker/backend
python3 -m venv venv
source venv/bin/activate          # Windows: venv\Scripts\activate
pip install -r requirements.txt   # fastapi, uvicorn, httpx, pytest
python -m pytest                  # all tests, about 1-2 seconds
```

Run the API and the dashboard in two terminals:

```bash
# terminal 1
cd gpu-job-broker/backend && source venv/bin/activate
uvicorn broker.api:app --reload          # http://127.0.0.1:8000, docs at /docs

# terminal 2
cd gpu-job-broker/frontend
npm install
npm start                                # http://localhost:4200
```

The API stores its state in `backend/broker.db` (SQLite). **Delete that
file to start from a clean state.**

---

## 4. Architecture

```
                 +--------------------+        +-----------------------+
  Browser  --->  | Angular dashboard  | -----> |  HTTP API  (api.py)   |
                 |  (frontend/)       |  JSON  |  FastAPI, one lock    |
                 +--------------------+        +-----------+-----------+
                                                           |
  scripts/replay.py  --------------------------------------+  (calls the same Broker)
                                                           v
   +-------------------------------------------------------------------------+
   |  Broker (scheduler.py)                                                  |
   |   - jobs, nodes, queue                                                  |
   |   - schedule(): placement, fair share, backfill, launch, backoff        |
   |   - handle(event): node_ready, node_failed, job_end, idle_check, retry  |
   |                                                                         |
   |   uses:  SimClock (clock.py)      heap of future events                 |
   |          IdleReaper (reaper.py)   decides which idle nodes to stop      |
   |          FakeProvider (provider.py)  launch_node / terminate_node       |
   +-----------------------------+-------------------------------------------+
                                 |
          save after every change|load on start
                                 v
                     +------------------------+       +-------------------------+
                     |  Store (store.py)      |       |  cost_report (costs.py) |
                     |  SQLite snapshot       |       |  reads jobs + nodes     |
                     +------------------------+       +-------------------------+

   models.py: Job, Node, NodeType, enums. Imported by everything, imports nothing.
```

Folder layout:

```
gpu-job-broker/
  backend/
    broker/
      models.py      data shapes only
      clock.py       simulated clock and event heap
      provider.py    fake cloud
      scheduler.py   the Broker: the core logic
      reaper.py      idle reaper
      store.py       SQLite save/load
      costs.py       cost report
      api.py         HTTP API
    scripts/replay.py   trace cleaning + replay + report
    tests/              automated tests
    requirements.txt, pytest.ini
  frontend/             Angular dashboard
  data/01a_trace.csv    one week of synthetic submissions
  docs/                 this guide, decisions, analysis, results, screenshot
```

**One rule holds everywhere: nothing waits.** No code sleeps, and no
code polls. Everything that will happen later is an event on the
simulated clock, and code only runs when an event fires or a request
comes in. That is what makes a week run in seconds, and it is also how
a real broker should talk to a slow cloud API.

---

## 5. Life of a job and a node

### Job states

```
             submit
               |
               v
  +--------> queued ----------- cancel ------------+
  |            |                                    |
  |  placed on a ready node                         v
  |            |                                cancelled
  |            v                                    ^
  |         running ----------- cancel -------------+
  |            |
  |     end (simulated, or /complete)
  |            |
  |            +--> succeeded
  |            +--> failed
```

A job never goes back from running to queued (there is no preemption).

### Node states

```
  launch_node()                 ready event                idle_check event
  ------------> booting ---------------------> ready -----------------------> terminated
                  |                              ^  |     (empty for N minutes,
                  |                              |  |      or reclaimed at the
                  |  node_failed event           |  |      10-node limit)
                  v  (3%, after 15 min)          |  |
                failed                    job starts / job ends
```

Billing runs from **launch** until **terminated** or **failed**, with a
minimum of 10 minutes.

### Worked example, step by step

This is exactly what happens on a fresh API (seed 42) when you submit
one job `vision, 2 GPUs, estimate 30 min, runs 20 min`. You can repeat
it by hand in [section 9.2](#92-scenario-a-the-life-of-one-job).

| Sim. time | What happens | Where in the code |
|---|---|---|
| 0:00 | `POST /jobs`. Job `j-000001` is created, status `queued`. | `api.submit` -> `Broker.submit` |
| 0:00 | A pass runs. No vision node exists, so the broker launches the cheapest type with 2 GPUs: `gpu-m`, node `n-0001`, status `booting`. Billing starts. | `Broker.schedule` -> `_try_launch` -> `_choose_type` |
| 0:00 | The provider says this node will **never** be ready (it is one of the 3%), and will report that at 15:00. An event `node_failed` is put on the clock for 15:00. | `FakeProvider.launch_node` |
| 15:00 | `node_failed` fires: `n-0001` becomes `failed` and stops billing. The job is still `queued`, so the pass launches a new `gpu-m`, `n-0002`. | `Broker.handle` |
| 21:54 | `node_ready` fires for `n-0002`. The pass places the job: status `running`, wait time 21.9 min. A `job_end` event is put at 41:54. | `_place_now` -> `_start` |
| 41:54 | `job_end` fires: job `succeeded`, node empty. The reaper puts an `idle_check` event at 51:54. | `_finish`, `IdleReaper.node_became_idle` |
| 51:54 | `idle_check` fires, node still empty: `n-0002` is terminated. | `IdleReaper.should_terminate`, `_terminate` |

Cost of that job, all charged to **vision**: `n-0001` billed 0:00 to
15:00 (15 min), `n-0002` billed from its launch at 15:00 to 51:54 (about
37 min, boot time included). That is about $3.90 in total. Only the 20
minutes of running on 2 of 4 GPUs counts as busy cost (about $0.75); the rest
is idle cost.

---

## 6. Module by module

Files are listed in the order they depend on each other. Each file has a
module docstring at the top explaining its design; read it with this
section.

### 6.1 `models.py`: the data

Only data and small derived properties. No logic, no imports from the
project, so anything can import it.

- **Enums** subclass `str`, so they become plain text in JSON and SQLite.
  - `Priority`: `low`, `normal`, `high`. `rank` gives 0 for high, 2 for
    low, for sorting.
  - `JobStatus`: `queued`, `running`, `succeeded`, `failed`,
    `cancelled`. `is_final` is true for the last three.
  - `NodeStatus`: `booting`, `ready`, `terminated`, `failed`.
- **`NODE_TYPES`** is ordered smallest first. Because price grows with
  size, "the first type that fits" is also "the cheapest type that
  fits". `smallest_type_for(gpus)` uses that; it raises `ValueError` for
  16 GPUs because no node is that big.
- **Constants**: `ALLOWED_GPUS = (1, 2, 4, 8)`,
  `MIN_BILLED_SECONDS = 600`, `MAX_NODES = 10`.
- **`Job`**: who, how many GPUs, estimate, priority, status, times,
  node. Two fields start with `sim_`: `sim_actual_minutes` and
  `sim_outcome`. They come from the trace and tell the simulator when
  and how the job ends. **The scheduler never reads them**; it decides
  from the estimate only, as the exercise requires.
- **`Node`**: type, owning team, times, `used_gpus`, the ids of running
  jobs, and `idle_since` (when it last became empty).

### 6.2 `clock.py`: simulated time

- `SimClock.now` is the current simulated time in seconds.
- `schedule(at, kind, **payload)` puts an `Event` on a **min-heap**
  (`heapq`), ordered by `(time, seq)`. `seq` is a counter, so two events
  at the same time run in the order they were scheduled. That keeps
  every run deterministic.
- `run_until(t, handle)` takes the earliest event, sets `now` to its
  time, calls `handle(event)`, and repeats until the next event is
  after `t`. Handlers may schedule new events; those run too if they
  fall before `t`. Finally `now = t`.
- `cancel(event)` only marks the event. `pop()` skips marked events.
  This is **lazy deletion**: removing from the middle of a heap costs
  O(n), marking costs O(1).
- `restore(event)` puts back an event loaded from the database after a
  restart, with its original time and `seq`.

Why a heap: the loop only needs "add event" and "take earliest event",
both O(log n). A sorted list would need O(n) inserts.

Event kinds used by the broker:

| Kind | Payload | Scheduled by | Effect |
|---|---|---|---|
| `node_ready` | `node_id` | launch | node becomes `ready`, pass runs |
| `node_failed` | `node_id` | launch (3%) | node becomes `failed`, pass runs |
| `job_end` | `job_id` | job start (if `sim_actual_minutes`) | job ends with `sim_outcome` |
| `idle_check` | `node_id`, `idle_since` | node becomes empty | terminate if still empty |
| `retry` | none | capacity failure | pass runs again after backoff |

### 6.3 `provider.py`: the fake cloud

`FakeProvider.launch_node(type_name, now)` behaves like the exercise's
cloud:

1. More than `MAX_NODES` alive -> `TooManyNodes`.
2. Inside an **outage window** -> `CapacityUnavailable`.
3. With a small chance (`outage_start_prob = 0.02`) this launch **opens**
   an outage window of 5 to 30 minutes and fails. This is how failures
   "come in bursts": one failure means the next ones fail too, for a
   while.
4. Otherwise a node id is returned with the time it will be ready
   (4 to 8 minutes), or, for 3% of nodes, the time (15 minutes) at which
   the provider will report that it never became ready.

The provider **does not touch the clock**. It returns when something
will happen, and the broker puts that on the clock. So a launch never
blocks the broker, and the provider can be tested with plain numbers.

All randomness comes from one `random.Random(seed)`. Same seed, same
run, every time. `state()` and `from_state()` save and restore the whole
provider, including the random generator, for restart safety.

### 6.4 `scheduler.py`: the broker (the core)

`Broker` holds `jobs`, `nodes` (all ever launched, kept for cost
history) and `queue` (a `dict` used as an ordered set of job ids: O(1)
add and remove, keeps insertion order).

**Public methods** (used by the API and the replay):

| Method | What it does |
|---|---|
| `submit(team, gpus, est, priority, idempotency_key, sim_actual_minutes, sim_outcome)` | Returns `(job, created)`. Same key again: `(first job, False)`. Validates GPUs (1/2/4/8) and estimate (> 0), queues the job, runs a pass. |
| `cancel(job_id)` | Queued: removed from the queue. Running: GPUs freed, end event cancelled. Final: no change. |
| `complete(job_id, succeeded)` | Ends a running job by hand. `ValueError` if not running. |
| `advance_to(t)` | Moves simulated time to `t`, handling events on the way. |
| `drain()` | Handles events until none are left (end of a replay). |

**The pass, `schedule()`**, runs after every change: submit, cancel,
job end, node ready, node failed, retry. It looks at every queued job
once, in policy order, and for each job tries:

1. **A ready node of the same team** with enough free GPUs. If several
   fit, **best fit**: the one with the fewest free GPUs, so big holes
   stay free for big jobs. (`_place_now`)
2. **A booting node of the same team** with spare capacity. The job is
   "promised" GPUs on it and stays queued; it will be placed when the
   node is ready. Without this, 10 queued jobs would launch 10 nodes.
   Promises are rebuilt from zero on every pass, so a failed node simply
   disappears from them. (`_promise_booting`)
3. **Launch a new node** for the team. (`_try_launch`)
   - During backoff: no call to the provider at all.
   - At 10 nodes: try to terminate an idle node to free a slot (see
     "node limit" below). If none can be freed, wait.
   - Node type: the cheapest that fits this job. When 3 or fewer slots
     are left (`scarce_slots`), size it for the team's whole uncovered
     queued demand, up to 8 GPUs, so the few slots carry more work.
   - `CapacityUnavailable` starts **exponential backoff**: 1, 2, 4, 8,
     then 15 minutes maximum. One `retry` event re-runs the pass when it
     ends. A successful launch resets the backoff.
4. If nothing worked: with the `fifo` policy, **stop the pass** (strict
   order, no backfill). With `fair`, **skip the job** and try the next
   one (backfill). If the job has waited more than 30 minutes
   (`starvation_s`), later jobs in this pass may not launch new nodes,
   so the next free slot goes to the starving job; later jobs may still
   use GPUs that are already free.

**Policy order** comes from a picker object:

- `FifoPicker`: all queued jobs by submit time.
- `FairPicker`: one list per team, each sorted by priority then age.
  `next()` takes the best job of the team with the **fewest GPUs in
  use**, counting GPUs handed out earlier in the same pass
  (`mark_served`). So if vision has 166 jobs waiting and nlp has 1,
  nlp's job is tried as soon as vision has more GPUs than nlp, not after
  all 166.

**Priority** therefore orders jobs **within** a team and breaks ties
between teams that are equally served. It does not let a team jump
ahead of a less-served team (teams choose their own priority, and nlp
marks almost everything high), and it never stops a running job.

**Node limit and reclaiming idle nodes.** At 10 alive nodes, a job that
needs a new node may cause an idle node to be terminated early
(`IdleReaper.pick_victim`, the node idle longest). Idle nodes of teams
that still have queued jobs are protected, **unless** that team already
has more GPUs in use than the team asking. Without that exception, a
team with a long queue keeps reusing its own nodes and holds all 10
slots for hours; a test found this.

**Events** are handled in `handle(event)`; see the table in 6.2.

**Restart support**: `attach_event(event)` puts a loaded event back on
the clock and re-links it to its owner (a job's end, a node's idle
check, the retry), so cancelling it later still works.

### 6.5 `reaper.py`: the idle reaper

- When a node becomes empty (job ended, or just booted with nothing to
  run), `node_became_idle` sets `idle_since = now` and schedules one
  `idle_check` at `now + idle_timeout_s` (default 10 minutes).
- When a job starts on the node, `node_became_busy` cancels that event.
- When the event fires, `should_terminate` checks the node is still
  ready, still empty, and that `idle_since` is the same value the event
  was created with. The last check catches a node that became busy and
  empty again in between: the old event is stale and does nothing.
- No polling anywhere: one event per idle period.

Why wait at all: a new node takes 4-8 minutes to boot and is billed at
least 10 minutes. Terminating immediately saves little and makes the
team's next job wait for a fresh boot.

### 6.6 `store.py`: restart safety

- One SQLite file, four tables: `meta` (JSON values: clock time,
  counters, backoff, config, provider state), `jobs`, `nodes`
  (including ended ones, which are the cost history), `events` (pending
  clock events).
- `save(broker)` deletes and rewrites all four tables **inside one
  transaction**. Either the whole snapshot is written or nothing is, so
  a crash during a save leaves the previous snapshot intact.
- `load()` rebuilds the clock at the saved time, the provider from its
  saved state, the broker with its config, then jobs, queue (in submit
  order), nodes, and finally events via `attach_event`. Returns `None`
  for an empty database.
- After a restart, simulated time continues where it stopped and nodes
  that were alive are still alive and billing, as the exercise requires.

A full snapshot on every change is simple and obviously correct; for a
week of data it takes milliseconds. With much more history the next
step would be saving only changed rows or an append-only event log.

### 6.7 `costs.py`: the cost report

`cost_report(broker, start, end)` returns, per team and in total:
`jobs` (submitted in the window), `gpu_hours`, `busy_cost`,
`idle_cost`, `total_cost`, `nodes`, plus `idle_share` in the total.

How it is computed, per node:

```
billed interval = launched_at .. max(ended_at, launched_at + 10 min)
                  (alive nodes: launched_at .. now)
node cost       = (overlap of billed interval with the window) x price per second
busy cost       = sum over its jobs of: run time in window x price per second x job GPUs / node GPUs
idle cost       = node cost - busy cost
GPU-hours       = sum over jobs of: job GPUs x hours run in the window
```

**Who pays:** the whole node cost goes to the node's team, because a
node only ever runs one team's jobs. Idle cost therefore covers boot
time, empty time, unused GPUs on a partly filled node, and never-ready
nodes, all charged to the team they were launched for, and shown
separately so it is visible.

Worked example (a test checks exactly this): a 1-GPU job on `gpu-s`,
boot 5 min, run 60 min, idle 10 min. Billed 75 min = $1.25. Busy $1.00,
idle $0.25, GPU-hours 1.0.

### 6.8 `api.py`: the HTTP API

- Built with FastAPI. Interactive documentation at
  `http://127.0.0.1:8000/docs`.
- `create_app(db_path, provider, config)` builds an app around one
  broker: it loads the last snapshot, or creates a new broker (default
  provider seed 42). `uvicorn broker.api:app` creates it lazily, using
  the `BROKER_DB` environment variable (default `broker.db`).
- **One lock** serialises every request, because FastAPI runs routes in
  a thread pool and the broker is not thread-safe.
- Every request that changes state saves a snapshot before returning.
- Times in requests and responses are ISO-8601 UTC strings of
  **simulated** time. Simulated time 0 is `sim_epoch` (default
  2025-03-03T00:00:00Z).

| Method | Path | Body / query | Success | Errors |
|---|---|---|---|---|
| POST | `/jobs` | `{team, gpus, estimated_minutes, priority?, idempotency_key?, actual_minutes?, outcome?}`, header `Idempotency-Key` | 201 new, 200 repeat | 422 invalid |
| GET | `/jobs` | `?status=&team=&limit=` | 200 list, newest first | |
| GET | `/jobs/{id}` | | 200 | 404 |
| POST | `/jobs/{id}/cancel` | | 200 | 404 |
| POST | `/jobs/{id}/complete` | `{succeeded}` | 200 | 404, 409 not running |
| GET | `/queue` | | 200 queued jobs, oldest first | |
| GET | `/nodes` | `?all=true` for ended nodes too | 200 | |
| GET | `/cost` | `?from=&to=` (ISO with zone) | 200 | 422 bad time |
| GET | `/clock` | | 200 | |
| POST | `/clock/advance` | `{minutes}` (0 < m <= 20160) | 200 | 422 |
| GET | `/summary` | | 200 headline numbers | |

`actual_minutes` and `outcome` are **simulation only**: they make the
job end by itself. Without them, a job runs until `/complete` or
`/cancel`.

### 6.9 `scripts/replay.py`: the week of trace

```bash
python scripts/replay.py                         # fair vs fifo + idle-timeout sweep
python scripts/replay.py --policy fair --seed 7
python scripts/replay.py --idle-minutes 5
python scripts/replay.py --out ../docs/replay_results.md
python scripts/replay.py --policy fair --db week.db   # save for the dashboard
```

Steps: `load_trace` reads and cleans the CSV, `replay` feeds the rows
into a fresh broker in time order (advancing the clock to each row's
time, then submitting), then `drain()`; `summarize` computes per team
the job count, wait p50 / p95 / max (nearest-rank percentiles), share
started within 10 minutes, GPU-hours, cost and idle cost.

Cleaning rules (all counted in the report):

| Problem in the trace | What the replay does |
|---|---|
| Times in `+01:00` / `-07:00` | Converted to UTC |
| Rows out of order | Sorted by UTC time (stable) |
| Exact duplicate rows | Treated as a retry: the key is derived from the whole row, so the broker returns the first job (14 rows) |
| Same second but different `actual_minutes` | Different jobs (the vision burst has many) |
| `gpus = 3` | Rounded up to 4 |
| `gpus = 16` | Rejected: no node is big enough |
| Unparseable rows | Skipped and counted |
| `failed` / `cancelled` rows | Run for `actual_minutes`, then end with that outcome |

### 6.10 `frontend/`: the dashboard

An Angular 21 app with **one standalone component** (`src/app/app.ts`,
`app.html`, `app.css`) and one service (`src/app/api.ts`).

- `api.ts`: TypeScript types matching the API responses, and
  `BrokerApi` with one method per endpoint. The API address defaults to
  `http://127.0.0.1:8000`; set `window.BROKER_API` in `index.html` to
  change it without rebuilding.
- `app.ts`: state is held in **signals**. Every 2 seconds, and right
  after any action, `refresh()` loads summary, queue, running jobs,
  nodes and cost **in parallel** (`forkJoin`). On error the old data
  stays and a red banner says the API cannot be reached.
- Clock buttons call `/clock/advance` (+10 min, +1 h, +1 day). **Play**
  advances 10 simulated minutes every 2 seconds.
- **Submit and idempotency:** the component keeps one key for the job
  being submitted. The button is disabled while the request is in
  flight (no double submit). If the request fails, the key is kept, so
  retrying is the same job. Only after the server confirms is a new key
  made. Submitting the same values again after success is a new job, on
  purpose: teams may run identical jobs.
- Each team gets a fixed colour, used on node cards, tables and bars.

---

## 7. Settings you can change

`BrokerConfig` (in `scheduler.py`):

| Setting | Default | Meaning |
|---|---|---|
| `idle_timeout_s` | 600 (10 min) | Grace period before an empty node is terminated |
| `policy` | `"fair"` | `"fair"` or `"fifo"` |
| `starvation_s` | 1800 (30 min) | Wait after which a job reserves the next node slot |
| `backoff_initial_s` | 60 | First wait after a capacity failure |
| `backoff_max_s` | 900 | Longest wait between launch attempts |
| `scarce_slots` | 3 | At this many free slots or fewer, size new nodes to team demand |
| `sim_epoch` | `2025-03-03T00:00:00+00:00` | Real date shown for simulated time 0 |

`ProviderConfig` (in `provider.py`):

| Setting | Default | Meaning |
|---|---|---|
| `boot_min_s`, `boot_max_s` | 240, 480 | Boot time range (4-8 min) |
| `never_ready_prob` | 0.03 | Share of nodes that never become ready |
| `never_ready_report_s` | 900 | When such a failure is reported (15 min) |
| `outage_start_prob` | 0.02 | Chance a launch opens an outage window |
| `outage_min_s`, `outage_max_s` | 300, 1800 | Outage window length (5-30 min) |

The config is saved in the database, so a restarted API keeps the
settings it was created with. To use different settings in the API,
delete `broker.db` and pass a config to `create_app`.

---

## 8. Testing: the automated tests

### 8.1 Running them

```bash
cd backend && source venv/bin/activate

python -m pytest                          # everything (about 1-2 s)
python -m pytest -v                       # one line per test
python -m pytest tests/test_scheduler.py  # one file
python -m pytest -k idle                  # tests whose name contains "idle"
python -m pytest tests/test_api.py::test_cancel_and_complete   # one test
python -m pytest -x --pdb                 # stop at the first failure and debug
```

`pytest.ini` sets `testpaths = tests` and hides deprecation warnings
from libraries.

**How the tests stay exact:** most tests use a "calm" provider with
`outage_start_prob=0` and `never_ready_prob=0`, so there is no
randomness unless a test turns it on on purpose. Tests that need
failures switch them on explicitly (for example `outage_start_prob=1.0`
for one call). All randomness is seeded, so every run gives the same
result.

### 8.2 Every test and what it proves

There are **43 test cases** (some are one function run with several
inputs).

**`tests/test_part1.py`: models, clock, provider (7)**

| Test | What it checks |
|---|---|
| `test_smallest_type_is_cheapest_fit` | 1 GPU -> gpu-s, 2 and 4 -> gpu-m, 8 -> gpu-l; 16 raises `ValueError` |
| `test_node_free_gpus` | `free_gpus` = total minus GPUs used by running jobs |
| `test_clock_runs_in_time_order_and_jumps` | Events run by time; equal times in schedule order; clock ends at `t` |
| `test_clock_cancel_and_chained_events` | A cancelled event is skipped; an event added by a handler still runs |
| `test_provider_boot_time_and_limit` | Boot is 4-8 min; the 11th node is refused; a terminated node frees a slot |
| `test_provider_failures_come_in_bursts` | One failure opens an outage; launches fail until it ends, then work |
| `test_provider_is_deterministic` | Two providers with the same seed give identical results |

**`tests/test_scheduler.py`: the broker and reaper (16)**

| Test | What it checks |
|---|---|
| `test_job_waits_for_boot_then_runs` | No node -> launch the cheapest fitting type; job starts after 4-8 min |
| `test_same_key_does_not_create_two_jobs` | Idempotency in the broker: same key returns the same job |
| `test_invalid_gpu_count_is_rejected[0]` / `[3]` / `[16]` | Only 1, 2, 4, 8 GPUs are accepted |
| `test_jobs_share_a_booting_node_instead_of_launching_more` | Two 2-GPU jobs of one team share one 4-GPU node; one launch only |
| `test_teams_never_share_a_node` | **Security**: another team's job gets its own node even if GPUs are free |
| `test_idle_node_is_reaped_after_timeout_not_before` | Still alive at N-1 min idle; terminated exactly at N min |
| `test_idle_node_is_reused_by_next_job` | A job arriving during the grace period starts at once on the idle node |
| `test_cancel_queued_and_running` | Cancel works in both states; running cancel frees GPUs; old end event is dropped |
| `test_trace_outcome_is_applied_at_actual_time` | A job marked failed ends as failed after its actual minutes |
| `test_outage_backs_off_instead_of_retry_storm` | During an outage the job waits; at most 7 launch calls in an hour; it then runs |
| `test_never_ready_node_does_not_strand_the_job` | A never-ready node is marked failed at 15 min and the job runs elsewhere |
| `test_node_limit_frees_an_idle_node_for_a_waiting_team` | At 10 nodes, an idle node of another team is terminated so a new team can launch |
| `test_fair_share_lets_a_small_team_through_a_burst` | Behind a burst of 30 big vision jobs, nlp waits less under fair than under FIFO |
| `test_same_seed_same_result` | Same seed and inputs give identical start times |

**`tests/test_store_costs.py`: restart safety and cost (7)**

| Test | What it checks |
|---|---|
| `test_restart_gives_exactly_the_same_run` | Save half way, load into a new broker, continue: every job and node identical to a run that never stopped; clock resumes at the saved time |
| `test_restart_keeps_nodes_billing_and_idempotency` | After restart a running node is still alive at the provider, a repeated key is still caught, and the reaper still works |
| `test_empty_database_loads_as_none` | First start returns `None` |
| `test_cost_splits_busy_and_idle_and_charges_the_team` | The worked example in 6.7: $1.25 total, $1.00 busy, $0.25 idle |
| `test_ten_minute_minimum_is_billed` | A node alive 2 minutes is billed 10 minutes |
| `test_partly_used_node_counts_unused_gpus_as_idle` | One 2-GPU job on a 4-GPU node: half the node is idle cost |
| `test_window_counts_only_the_overlap` | A window covering half a run counts half the GPU-hours |

**`tests/test_api.py`: the HTTP API (10)**

| Test | What it checks |
|---|---|
| `test_submit_get_and_lifecycle` | 201 queued -> advance -> running -> advance -> succeeded |
| `test_idempotency_header_returns_same_job` | Same `Idempotency-Key`: 201 then 200, same id, one job |
| `test_invalid_input_is_422[bad0..bad4]` | gpus 3, gpus 16, estimate 0, priority "urgent", empty team: all 422 |
| `test_cancel_and_complete` | Cancel a queued job; complete a running one as failed; completing again 409; unknown job 404 |
| `test_queue_nodes_cost_summary` | `/queue`, `/nodes?all=true`, `/cost`, `/summary` agree; cost window works; bad time 422 |
| `test_server_restart_keeps_everything` | A new app on the same database shows the same clock, job and nodes |

**`tests/test_replay.py`: trace cleaning and replay (3)**

| Test | What it checks |
|---|---|
| `test_cleaning_rules` | A small CSV with a time zone, out-of-order row, exact duplicate, near-duplicate, gpus 3, gpus 16 and a junk row: each rule applied and counted |
| `test_full_trace_replays_quickly_and_completely` | The real trace: 14 duplicates caught, 479 jobs, every job final, no node left billing |
| `test_cli_writes_report` | The command line writes the markdown report and the database |

### 8.3 What is not covered by automated tests

- The dashboard has no automated tests; it is tested by hand (9.8).
- Performance is checked only by the replay running in about 2 seconds.
- Concurrency in the API is handled by one lock and is not load-tested.

---

## 9. Testing by hand

All examples assume the API runs on `127.0.0.1:8000`. **Start each
scenario from a clean state**: stop uvicorn, delete `backend/broker.db`,
start uvicorn again. Commands use `curl`; you can do the same from the
`/docs` page by clicking "Try it out".

A small helper saves typing:

```bash
API=http://127.0.0.1:8000
post() {   # post PATH [JSON_BODY] [IDEMPOTENCY_KEY]
  local body="${2:-}"; [ -n "$body" ] || body='{}'
  curl -s -X POST "$API$1" -H 'Content-Type: application/json' ${3:+-H "Idempotency-Key: $3"} -d "$body"; echo
}
get()  { curl -s "$API$1"; echo; }
```

### 9.1 Smoke test

```bash
get /clock          # {"now":"2025-03-03T00:00:00+00:00"}
get /summary        # all counts 0, cost 0
```

### 9.2 Scenario A: the life of one job

This reproduces the worked example in section 5 (fresh database,
default seed 42).

```bash
post /jobs '{"team":"vision","gpus":2,"estimated_minutes":30,"actual_minutes":20}'
# 201, "status":"queued"
get /nodes            # n-0001, gpu-m, booting

post /clock/advance '{"minutes":16}'
get /nodes            # n-0001 is gone from the alive list (it failed at 15 min); n-0002 booting
get "/nodes?all=true" # n-0001 "failed", n-0002 "booting"

post /clock/advance '{"minutes":9}'      # now 25 min
get /jobs/j-000001    # "running", "node_id":"n-0002", wait_minutes about 21.9

post /clock/advance '{"minutes":20}'     # now 45 min
get /jobs/j-000001    # "succeeded"
get /nodes            # n-0002 ready, idle_minutes about 3

post /clock/advance '{"minutes":15}'     # now 60 min
get /nodes            # [] : n-0002 was terminated at about 51.9 min
get /cost             # vision: total about 3.90, of which busy about 0.75
```

What this shows: launch of the cheapest fitting node, a never-ready
node being written off, the job moving to a new node, the simulated
end, the idle grace period and the reaper.

### 9.3 Scenario B: idempotency

```bash
post /jobs '{"team":"nlp","gpus":1,"estimated_minutes":15}' key-1   # 201, j-000001
post /jobs '{"team":"nlp","gpus":1,"estimated_minutes":15}' key-1   # 200, same id
post /jobs '{"team":"nlp","gpus":1,"estimated_minutes":15}' key-2   # 201, j-000002 (new key = new job)
get "/jobs?team=nlp"     # exactly 2 jobs
```

Same key means the same request (a retry). Same values with a new key
is a new job.

### 9.4 Scenario C: security and sharing

```bash
post /jobs '{"team":"vision","gpus":2,"estimated_minutes":60}'
post /jobs '{"team":"vision","gpus":2,"estimated_minutes":60}'
post /jobs '{"team":"speech","gpus":1,"estimated_minutes":60}'
post /clock/advance '{"minutes":30}'
get /nodes
```

Expect: the two vision jobs **share one** `gpu-m` (4 GPUs, 4 used); the
speech job is on **its own** `gpu-s`, never on the vision node, even if
it had free GPUs. (Seed 42 may add a failed node on the way; check
`?all=true`.) These jobs have no `actual_minutes`, so they keep running
until you end them:

```bash
post /jobs/j-000001/complete '{"succeeded":true}'
post /jobs/j-000001/complete '{"succeeded":true}'   # 409: not running any more
```

### 9.5 Scenario D: cancel

```bash
post /jobs '{"team":"forecast","gpus":8,"estimated_minutes":60}'
post /jobs/j-000001/cancel           # "cancelled" while queued
post /jobs '{"team":"forecast","gpus":1,"estimated_minutes":60}'
post /clock/advance '{"minutes":30}'
post /jobs/j-000002/cancel           # "cancelled" while running; node becomes idle
get /nodes                            # used_gpus 0, idle_minutes 0
post /jobs/j-999999/cancel           # 404
```

### 9.6 Scenario E: validation

```bash
post /jobs '{"team":"nlp","gpus":3,"estimated_minutes":15}'          # 422
post /jobs '{"team":"nlp","gpus":16,"estimated_minutes":15}'         # 422
post /jobs '{"team":"nlp","gpus":1,"estimated_minutes":0}'           # 422
post /jobs '{"team":"nlp","gpus":1,"estimated_minutes":15,"priority":"urgent"}'   # 422
get "/cost?from=yesterday"                                           # 422
post /clock/advance '{"minutes":0}'                                  # 422
```

### 9.7 Scenario F: restart safety

```bash
post /jobs '{"team":"nlp","gpus":4,"estimated_minutes":60,"actual_minutes":120}' r-1
post /clock/advance '{"minutes":30}'
get /clock; get /nodes; get /jobs/j-000001     # note clock, node, "running"
```

Stop uvicorn (Ctrl+C) and start it again **without** deleting
`broker.db`. Then:

```bash
get /clock; get /nodes; get /jobs/j-000001     # identical to before
post /jobs '{"team":"nlp","gpus":4,"estimated_minutes":60}' r-1   # 200: key remembered
post /clock/advance '{"minutes":200}'
get /jobs/j-000001                              # "succeeded": its end event survived
get "/nodes?all=true"                           # node terminated by the reaper
```

### 9.8 Scenario G: the dashboard

With the API and `npm start` running, open http://localhost:4200.

| Step | Expected |
|---|---|
| Stop uvicorn | Red banner "Cannot reach the API"; old data stays |
| Start uvicorn | Banner disappears within 2 s |
| Submit a job (defaults) | Queue shows 1 job; a node card appears as `booting` |
| Double-click Submit quickly | Only one job is added; the button shows "Submitting…" |
| +10 min | Node `ready`, job moves from Queue to Running, GPU squares fill in the team colour |
| Submit a job for another team | It gets its own node card in another colour |
| Cancel in the Queue or Running table | Job disappears; node GPUs free |
| Play, wait, Pause | Clock moves 10 min every 2 s; jobs finish; idle nodes show "idle N min" and then disappear |
| Cost table | One row per team; bar shows busy (colour) and idle (grey stripes); total and idle % in the footer |
| Wait time over 10 min | Shown in red in the Queue |

To see a whole week in the dashboard:

```bash
python scripts/replay.py --policy fair --db week.db
BROKER_DB=week.db uvicorn broker.api:app
```

(The week has ended in that state, so the queue is empty and the cost
table is the interesting part.)

### 9.9 Scenario H: the replay and the policy comparison

```bash
python scripts/replay.py
```

Check in the output:

- **Data cleaning**: 494 rows, 15 time zones converted, 15 out of order,
  14 duplicates, 1 rounded up, 1 rejected (line 393, 16 GPUs), 0
  unparseable.
- **Policy fair vs fifo**: per-team wait times. Platform's p95 is much
  lower under fair (about 14 vs 124 min with seed 42); vision's is a
  bit higher. Total cost is within about 1% between the two.
- **Idle timeout sweep**: cost rises as the timeout grows.

Try other seeds (`--seed 1` ... `--seed 5`) to see that the conclusion
holds and only the exact numbers move.

### 9.10 Scenario I: provider failures, in Python

Failures are random in the API, so they are easiest to force in a
Python shell (from `backend/`):

```python
from broker.provider import FakeProvider, ProviderConfig
from broker.scheduler import Broker

# Outage: the first launch opens a 20-minute outage
p = FakeProvider(seed=1, config=ProviderConfig(outage_start_prob=1.0,
                                               outage_min_s=1200, outage_max_s=1200))
b = Broker(p)
job, _ = b.submit("speech", 8, 60, sim_actual_minutes=10)
p.cfg.outage_start_prob = 0.0
for m in (1, 3, 7, 15, 31, 40):
    b.advance_to(m * 60)
    print(m, "min:", job.status.value, "launch calls:", p.launches)
# Expected: queued until the outage ends, with only 6 launch calls in
# total (at 0, 1, 3, 7, 15 and 30 min: backoff 1, 2, 4, 8, then 15 max).
# The launch at 30 min works; after the 4-8 min boot the job is running
# at 40 min.
```

---

## 10. Debugging tips and pitfalls

- **"My node stays booting in the dashboard."** Time is simulated.
  Nothing happens until you press +10 min or Play.
- **"The first job on a fresh API waits more than 15 minutes."** With
  seed 42 the very first launch is one of the 3% never-ready nodes. That
  is correct behaviour (see section 5).
- **Looking inside the broker:** in a Python shell, `b.queue`,
  `b.nodes`, `b.jobs`, and `b.clock.pending()` (upcoming events, soonest
  first) show the whole state.
- **Look inside the database:** `sqlite3 broker.db "select id, status,
  team from nodes"`.
- **Pitfall fixed once, do not reintroduce:** `SimClock` defines
  `__len__`, so an empty clock is *falsy*. `clock or SimClock()` would
  silently replace a loaded clock with a new one at time 0. Always use
  `clock if clock is not None else SimClock()`.
- **Pitfall:** never read `sim_actual_minutes` or `sim_outcome` in
  scheduling code. The scheduler must decide from the estimate alone.
- **Pitfall:** if you add state to the broker, add it to
  `Store.save` and `Store.load`, or a restart will lose it.
  `test_restart_gives_exactly_the_same_run` will usually catch this.
- **Pitfall:** new randomness must come from the provider's seeded
  `rng`, never from the global `random` module, or runs stop being
  reproducible.

---

## 11. How to extend it

**Add a node type.** Add it to `NODE_TYPES` in `models.py`, keeping the
list ordered by size (and so by price). `smallest_type_for` and the
cost report pick it up automatically.

**Add a scheduling policy.** Write a picker class with `next()`,
`mark_served(job)` and `served_of(team)` (see `FifoPicker` and
`FairPicker`), accept its name in `BrokerConfig.policy` and in
`Broker.__init__`, and choose it in `schedule()`. Add it to
`replay.py`'s `--policy` choices to compare it on the trace.

**Add an API endpoint.** Add a route in `create_app` in `api.py`. Use
`with lock:` for reads and `with changing() as b:` for writes (it saves
after the change). Add a test in `tests/test_api.py` with the calm
provider.

**Use a real cloud.** Write a class with the same methods as
`FakeProvider` (`launch_node`, `terminate_node`, `node_failed`,
`alive`, `state`). A real cloud would report readiness through a
callback or polling; turn that into `node_ready` / `node_failed` events
for the broker, and replace the simulated clock with wall-clock time.

---

## 12. Known limitations

- **Small nodes can hold the 10 slots during a burst.** In the replay's
  vision burst all 10 slots were used but only 43 GPUs, because small
  nodes stay busy and are never swapped for 8-GPU nodes. Next step:
  when the queue is deep and slots are full, stop placing on small nodes
  so they drain, then replace them.
- **Interruptible nodes are not used** (no checkpointing, so a reclaimed
  node loses its jobs' work).
- **No preemption:** high priority never stops a running job.
- **No authentication:** the team name comes from the request body.
- **One process:** one broker per database; no multi-instance setup.
- **Full snapshot persistence:** fine for this scale, would need an
  event log or incremental writes for long histories.
- **Dashboard has no automated tests.**
