# Replay analysis

Numbers come from `docs/replay_results.md` (seed 42) and a check over
seeds 1-5 (averages below), so the conclusions are not one lucky run.

## What happens in the week

- 494 rows -> 479 jobs after cleaning (14 exact duplicates caught as
  retries, 1 job of 16 GPUs rejected, 1 job of 3 GPUs rounded to 4).
- Total cost about **$3,050-3,150**, of which about **26% is idle**
  (boot time, the 10-minute grace period, unused GPUs on part-full
  nodes, and never-ready nodes). Finance's "a third was idle" is close
  to what this fleet would see too.
- The week is dominated by one event: on Wednesday about 06:10 UTC the
  vision team submits **166 one-GPU jobs in five minutes**. With at most
  10 nodes (80 GPUs), that burst cannot start within 10 minutes under
  any policy. Vision's p95 wait is about 2.5 hours either way.

## Fair share vs FIFO (average over seeds 1-5)

| team | p95 wait fair | p95 wait FIFO | max wait fair | max wait FIFO |
|---|---:|---:|---:|---:|
| platform | 12.7 | 123.0 | 20.5 | 124.0 |
| forecast | 12.1 | 23.2 | 24.1 | 44.8 |
| speech | 32.7 | 30.5 | 40.8 | 117.9 |
| nlp | 19.2 | 19.7 | 39.1 | 36.0 |
| vision | 153.6 | 133.4 | 161.7 | 139.0 |
| all jobs | 144.5 | 126.1 | 161.7 | 139.0 |

(minutes)

- **Fair share protects the other teams from vision's burst.** Under
  FIFO, platform jobs submitted just after the burst wait about 2 hours;
  under fair share they wait about 13 minutes at p95. Speech's worst
  case drops from about 2 hours to 40 minutes.
- **Vision pays for it**, about 20 minutes more at p95, because its
  burst is no longer allowed to take every slot first.
- **The all-jobs p95 looks worse under fair share.** That is expected:
  vision is 53% of all jobs, so the overall p95 is mostly vision's p95.
  Per-team numbers are the honest view; an overall percentile hides
  that FIFO lets one team's burst stall four others.
- **Cost is the same within noise** (differences of about ±1.5%
  across seeds, in both directions). The policy decides who waits, not
  how much is spent; cost is set by placement, node sizing and the
  idle timeout.

Decision: keep **fair share** as the default. The cost of one team
waiting a bit longer for a burst it caused is better than four teams
being blocked by it, and that is the behaviour people would complain
about ("my job should start within 10 minutes").

## Idle timeout

From the sweep in `replay_results.md`: total cost rises from about
$2,890 (timeout 0) to $3,070 (10 min) and $3,270 (30 min), while wait
times barely move in this trace. The trace has gaps between a team's
jobs that are mostly longer than the grace period, so keeping nodes
warm seldom pays off here.

Chosen default: **10 minutes**. A lower timeout saves about 5% on this
trace, but this trace is one week; a timeout of 0 would make every
burst of short jobs pay a fresh 4-8 minute boot and 10-minute minimum
each time. The timeout is a setting (`idle_timeout_s`), so it can be
tuned once real data shows the gaps between a team's jobs. This is the
first thing I would revisit with Finance.

## What this does not show

- One trace, a fake provider and a simple outage model. Real outages
  and boot times will differ.
- Wait times include node boot (4-8 min), so "start within 10 min"
  can only be met for a cold start if the boot is quick. Only a pool of
  warm nodes would fix that, at a cost the idle numbers above show.
