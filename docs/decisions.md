# Decisions and assumptions

Each item: what I decided, and why. Where the exercise left something
open, the assumption is written down here.

## Weighing the stakeholders

| Who | Ask | Weight | How it is handled |
|---|---|---|---|
| Security | No two teams on one machine | Hard rule | A node belongs to one team. Costs some packing efficiency; worth it. |
| ML engineers | Start within 10 minutes | Strong goal, not a guarantee | Reuse warm nodes, share a team's node, fair share so one team's burst does not block others. A cold start alone takes 4-8 min of boot. |
| Finance | Idle is a third of the bill; who is accountable? | Strong | Idle reaper, cheapest fitting node, idle cost reported per team. |
| Platform team | Do not page us every week | Strong | Backoff instead of retry storms, never-ready nodes handled, restart safety, idempotent submit. |

## Scheduling

- **Placement order:** a ready node of the same team with enough free
  GPUs (best fit: fewest free GPUs left), then a booting node of the
  team with spare promised capacity, then launch a new node.
- **Node size:** the cheapest type that fits the job (gpu-s is also the
  cheapest per GPU). When 3 or fewer node slots remain, size the new
  node for the team's whole uncovered demand (up to 8 GPUs), so the
  10-node cap carries more work.
- **Fairness (open in the exercise):** the next job is taken from the
  team with the fewest GPUs in use, counting GPUs handed out earlier in
  the same pass. Simple, explainable, and it stops one burst from
  taking every slot. Compared with FIFO in `analysis.md`.
- **Priority (open in the exercise):** orders jobs within a team and
  breaks ties between equally served teams. It does not override
  fairness across teams (teams set their own priority; nlp marks most
  jobs high) and does not preempt running jobs (no wasted work).
- **Backfill:** a job that cannot be placed is skipped so jobs behind it
  can use free GPUs. To avoid starving big jobs, a job waiting more
  than 30 minutes blocks later jobs from launching *new* nodes, so the
  next free slot goes to it.
- **Node cap:** at 10 alive nodes, an idle node may be terminated early
  to make room. Idle nodes of teams that still have queued jobs are
  kept, unless that team is better served than the team asking. Without
  this, a team with a long queue holds all 10 slots for hours (found by
  a test).

## Provider

- Capacity failures come in bursts: modelled as an outage window of
  5-30 minutes opened by an unlucky launch.
- On `CapacityUnavailable`: exponential backoff 1, 2, 4, 8, 15 min. No
  provider calls during backoff; one retry event re-runs the pass.
- Never-ready nodes (3%): billed until the failure report at 15 min,
  then marked failed; their jobs, still queued, go to another node.
- Launch never blocks: the provider returns when the node will be
  ready, and "node ready" is a separate event.
- **Interruptible nodes: not used.** See README, "What I cut".

## Idle reaper

- An empty node is terminated after **N = 10 minutes** (`idle_timeout_s`).
  Boot takes 4-8 min and every node bills at least 10 min, so killing
  at once saves little and makes the next job wait. The sweep in
  `replay_results.md` shows cost vs N for this trace.

## Cost

- Per-second billing from launch, minimum 10 minutes per node; alive
  nodes are billed up to now.
- GPU-hours = GPUs requested x hours run (as defined in the exercise).
- **Idle cost goes to the node's team.** The node was launched for that
  team and kept warm for it. Idle cost = node cost minus the share of
  the node used by jobs, so it covers boot, empty time and unused GPUs.
  It is shown separately, not hidden in an overhead line.

## Restart safety

- Full snapshot in one SQLite transaction after every state change:
  jobs, nodes (including ended ones, the cost history), pending events,
  counters, config and the fake provider's state including its RNG.
- After a restart, time resumes where it stopped and alive nodes keep
  billing, as the exercise asks. A test compares a restarted run with an
  uninterrupted one: identical.

## Data cleaning (trace)

- Time zones converted to UTC (15 rows), then sorted (15 out of order).
- Exact duplicate rows after UTC conversion (14): treated as client
  retries. The trace has no client key, so the replay derives one from
  the whole row. Rows that differ in `actual_minutes` are different
  jobs, even when submitted in the same second.
- `gpus = 3` (1 row): rounded up to 4, the smallest allowed size that
  satisfies the request.
- `gpus = 16` (1 row): no node has 16 GPUs and a job runs on one node,
  so it is rejected and reported, as the API would (422).
- Failed and cancelled rows run for `actual_minutes`, then end with that
  outcome; they count for cost and wait time (as the exercise says).

## Where cost really leaks (design must handle these)

Scheduler CPU time is microseconds; node billing is per minute. Cost is
set by decisions and by the system getting blocked, not by data
structures.

| Risk | What goes wrong | How the design handles it |
|---|---|---|
| Head-of-line blocking | A big job at the front cannot be placed, small jobs behind it wait while GPUs sit idle | Backfill, with a starvation guard |
| Blocking provider calls | Scheduler waits on a slow launch | Launch is fire-and-forget; "node ready" is its own event |
| Retry storm | Provider outage, retries every second | Exponential backoff, no calls during backoff |
| Leaked nodes after restart | Service forgets nodes it launched; they bill forever | Every node saved; alive nodes reloaded on start |
| Node never ready | 15 min billed, jobs stuck | Marked failed on report; jobs re-placed |
| Small nodes hold the slots | 10 slots full but only 43 GPUs during a burst | Not solved yet: next step in README |
