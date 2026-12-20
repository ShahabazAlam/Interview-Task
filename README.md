# GPU Job Broker

Take-home exercise for the R&D Engineer 4 (Full-stack) role. A service
that accepts GPU jobs from teams, places them on rented nodes, starts
and stops nodes to control cost, and reports cost per team. Everything
runs on a **simulated clock** against a **fake cloud provider**, so a
week of traffic replays in about two seconds.

![Dashboard during the Wednesday vision burst](docs/dashboard.png)

New to the code? Read the **[developer guide](docs/GUIDE.md)**: architecture,
every module, every test, and step-by-step scenarios to test it by hand.

## Quick start

Requirements: Python 3.10+, and Node `^20.19`, `^22.12` or `24+` for the dashboard.

```bash
# Backend
cd backend
python3 -m venv venv && source venv/bin/activate
pip install -r requirements.txt

python -m pytest                      # 43 tests, about 1 second
python scripts/replay.py              # replay the week, fair vs FIFO (about 2 s)
uvicorn broker.api:app --reload       # API on http://127.0.0.1:8000, docs at /docs

# Dashboard (second terminal)
cd frontend
npm install
npm start                             # http://localhost:4200
```

On the dashboard, submit a job and press **+10 min** or **Play** to move
simulated time; nodes boot, jobs run and idle nodes are reaped.

To look at a whole replayed week in the dashboard instead:

```bash
cd backend
python scripts/replay.py --policy fair --db week.db
BROKER_DB=week.db uvicorn broker.api:app
```

State lives in `backend/broker.db` (SQLite). Delete it to start fresh.

## Repository layout

```
backend/
  broker/
    models.py     Job, Node, node types (data only)
    clock.py      simulated clock: heap of events, lazy cancel
    provider.py   fake cloud: 4-8 min boot, 3% never ready, burst outages, 10-node cap
    scheduler.py  the broker: placement, fair share, backfill, backoff
    reaper.py     idle reaper (grace period N minutes)
    store.py      SQLite snapshot, restart safety
    costs.py      cost report: GPU-hours, busy vs idle cost per team
    api.py        HTTP API (FastAPI)
  scripts/replay.py   trace cleaning, replay, report
  tests/              43 tests
frontend/         Angular 21 dashboard (one standalone component)
data/01a_trace.csv
docs/
  decisions.md        every decision and assumption, with reasons
  analysis.md         what the replay shows
  replay_results.md   generated report
```

## HTTP API

Times are ISO-8601 UTC strings of simulated time. Full schema at `/docs`.

| Method | Path | What it does |
|---|---|---|
| POST | `/jobs` | Submit `{team, gpus, estimated_minutes, priority}`. Send an `Idempotency-Key` header: a repeat returns the first job with 200 instead of 201. Optional `actual_minutes` and `outcome` make the job end by itself (simulation). |
| GET | `/jobs?status=&team=` | List jobs, newest first |
| GET | `/jobs/{id}` | One job, including wait time |
| POST | `/jobs/{id}/cancel` | Cancel a queued or running job |
| POST | `/jobs/{id}/complete` | `{succeeded}`: report that a running job ended |
| GET | `/queue` | Queued jobs, oldest first |
| GET | `/nodes?all=false` | Alive nodes (all nodes with `all=true`) |
| GET | `/cost?from=&to=` | GPU-hours and cost per team for a window |
| GET | `/clock`, POST `/clock/advance` | Read or move simulated time (`{minutes}`) |
| GET | `/summary` | Headline numbers for the dashboard |

```bash
curl -X POST localhost:8000/jobs -H 'Content-Type: application/json' \
     -H 'Idempotency-Key: abc-1' \
     -d '{"team":"nlp","gpus":4,"estimated_minutes":60,"priority":"high"}'
curl -X POST localhost:8000/clock/advance -H 'Content-Type: application/json' -d '{"minutes":30}'
curl 'localhost:8000/cost?from=2025-03-03T00:00:00Z&to=2025-03-04T00:00:00Z'
```

## Main decisions (details in [docs/decisions.md](docs/decisions.md))

- **Security first:** a node belongs to one team and only runs that
  team's jobs. Non-negotiable, so it also settles idle-cost attribution.
- **Fairness:** the next job comes from the team with the fewest GPUs in
  use. Priority orders jobs *within* a team and breaks ties; it does
  not let a team jump the queue across teams, because teams choose
  their own priority (nlp marks most jobs high). High priority does not
  preempt running jobs.
- **Backfill** past jobs that cannot be placed; a job waiting more than
  30 min reserves the next free node slot so big jobs do not starve.
- **Cost:** cheapest node that fits; jobs share a team's node; idle
  nodes are reaped after 10 min (configurable); at the 10-node cap a
  less-served team can reclaim an idle node of a better-served team.
- **Provider failures:** exponential backoff 1 to 15 min with no calls
  in between (no retry storm); never-ready nodes are written off at 15 min
  and their jobs placed elsewhere. Launches never block the scheduler.
- **Idle cost is charged to the node's team** and reported separately,
  so Finance sees who is accountable and how much is idle.
- **Restart safety:** atomic SQLite snapshot after every change,
  including pending events and the fake provider's state; a test checks
  a restarted run is identical to one that never stopped.
- **Interruptible nodes are not used** (see "What I cut").

## Results (details in [docs/analysis.md](docs/analysis.md))

- 494 rows cleaned to 479 jobs (14 exact duplicates caught as retries,
  1 job of 16 GPUs rejected, 1 job of 3 GPUs rounded to 4).
- Total cost about $3,050-3,150 for the week; about **26% is idle**.
- Fair share vs FIFO, averaged over 5 seeds: during vision's burst of
  166 jobs, **platform's p95 wait falls from about 123 to 13 min**;
  vision pays about 20 min more at p95; cost is the same within noise.

## What I cut, and what I would do next

1. **Interruptible nodes (35% of the price).** Not used. With a 2-minute
   notice and no checkpointing, a reclaimed node loses its jobs' work.
   Next: offer them only for low-priority jobs that opt in, restart
   those jobs from scratch, and count the lost work in the cost report.
2. **Resize the fleet under pressure.** The dashboard screenshot shows
   the burst with all 10 slots used but only 43 GPUs, because small nodes
   launched earlier stay busy and are never replaced by 8-GPU nodes.
   Next: when the queue is deep and slots are full, stop placing new
   jobs on small nodes so they drain, then replace them with gpu-l.
3. **Preemption for high priority.** Deliberately not done (wasted work,
   abuse risk). Would need a per-team budget for high priority first.
4. **Operations, so the platform team is not paged weekly:** metrics
   (queue age, idle share, launch failures), an alert only when the
   oldest job waits more than 30 min, and a daily cost-per-team email.
5. **Storage:** append-only event log instead of full snapshots once
   history grows; Postgres if more than one broker instance is needed.
6. **Auth** (team identity from a token, not from the request body) and
   per-team budgets.
7. **Frontend tests** (component tests for the dashboard) and a cost
   window picker in the UI. The API already supports any window.

## AI use

<!-- TODO (Shahabaz): check this matches what you did. -->
I used **Claude** (Anthropic) throughout, as a pair programmer:
understanding the assignment, discussing design choices (fairness,
priority, idle cost, data cleaning), writing most of the code, tests
and documentation, and running the replay. I reviewed the design
decisions, asked for changes, and I can explain and modify every part
of the code. Two bugs found during the work are documented in the git
history (the fairness gap at the node limit, and the restart resetting
the clock).

## Time

- Received: 17 Dec 2026, about 11:30 IST
- Started: 19 Dec 2026, 09:13 IST (first commit)
- Finished: 20 Dec 2026, about 3:00 IST
- Hours actually worked (including time with AI tools): about 9 hours,
  spread over several days. This is well over the 3-hour cap: part of it
  went into understanding the problem and the data before writing code.
