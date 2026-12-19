# Decisions and assumptions

- Data cleaning:
- Fairness policy:
- Priority meaning:
- Idle cost attribution:
- Idle timeout N:
- Interruptible nodes:
- Cut / next steps:

## Where cost really leaks (design must handle these)

Scheduler CPU time is microseconds; node billing is per minute. Cost is
set by decisions and by the system getting blocked, not by data
structures.

| Risk | What goes wrong | How the design handles it | Part |
|---|---|---|---|
| Head-of-line blocking | A big job at the front cannot be placed, small jobs behind it wait while GPUs sit idle | Backfill: place later jobs that fit; cap how long a big job can be skipped | 2 |
| Blocking provider calls | Scheduler waits on a slow launch, everything stops | Launch is fire-and-forget; "node ready" is its own event | 1-2 |
| Retry storm | Provider outage, system retries every second | Exponential backoff + circuit breaker per node type | 2 |
| Leaked nodes after restart | Service forgets nodes it launched, they bill forever | Every node saved to SQLite; reload alive nodes on start | 3 |
| Node never ready | 15 minutes billed, jobs stuck waiting for it | Treat as failed on timeout, re-place its jobs | 2 |
