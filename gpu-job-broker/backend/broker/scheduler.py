"""The broker core: accepts jobs, places them on nodes, starts and stops nodes.

Everything happens in response to events, never by polling:

    submit / cancel / complete (API)  --.
    node_ready, node_failed            --+--> schedule() pass
    job_end, retry (backoff over)      --'
    idle_check                         -----> reaper decides, maybe terminate

One scheduling pass looks at the queued jobs in policy order and, for
each one, tries in this order:

    1. a READY node of the same team with enough free GPUs (best fit),
    2. a BOOTING node of the same team with spare promised capacity,
    3. launching a new node for the team.

Policies
    ``fair`` (default):
        Teams take turns: the next job comes from the team with the
        fewest GPUs in use (running + promised in this pass). Within a
        team, higher priority goes first, then older jobs. A job that
        cannot be placed is skipped so jobs behind it still run
        (backfill). A job that has waited longer than ``starvation_s``
        stops later jobs from launching *new* nodes, so the next free
        slot goes to it; later jobs may still use already-free GPUs.
    ``fifo`` (the alternative for comparison):
        Strict submit order, no backfill: the first job that cannot be
        placed blocks everything behind it.

What priority means here
    Priority orders jobs *within* a team and breaks ties between teams.
    It does not preempt running jobs (no work is thrown away), and it
    does not let a team jump ahead of less-served teams: teams set their
    own priority, so cross-team priority would let one team claim the
    fleet just by labelling every job "high".

Security
    A node belongs to the team it was launched for and only runs that
    team's jobs, so two teams' data never share a machine.

Provider failures
    ``CapacityUnavailable`` starts an exponential backoff (1, 2, 4 ... up
    to 15 minutes). During backoff no launch is attempted at all, which
    acts as a circuit breaker against retry storms; one ``retry`` event
    re-runs the pass when backoff ends. Jobs simply stay queued. A node
    that never becomes ready is marked failed when the provider says so,
    and the jobs that were waiting for it are placed elsewhere.
"""
from __future__ import annotations

import math
from collections import defaultdict
from dataclasses import dataclass

from .clock import Event, SimClock
from .models import (ALLOWED_GPUS, MAX_NODES, Job, JobStatus, Node, NodeStatus,
                     NodeType, Priority, smallest_type_for)
from .provider import CapacityUnavailable, FakeProvider, TooManyNodes
from .reaper import IdleReaper


@dataclass
class BrokerConfig:
    """Knobs for the broker. Defaults are the choices documented above.

    Attributes:
        idle_timeout_s: Grace period before an empty node is terminated.
        policy: ``"fair"`` or ``"fifo"``.
        starvation_s: Wait after which a job reserves the next node slot.
        backoff_initial_s: First wait after a capacity failure.
        backoff_max_s: Longest wait between launch attempts.
        scarce_slots: When this few node slots (or fewer) are left, new
            nodes are sized for the team's whole queued demand instead of
            just the one job, so the 10-node limit is used efficiently.
        sim_epoch: Real-world UTC time that simulated time 0 stands for.
            Only used to show readable dates in the API and the UI.
    """

    idle_timeout_s: float = 10 * 60
    policy: str = "fair"
    starvation_s: float = 30 * 60
    backoff_initial_s: float = 60
    backoff_max_s: float = 15 * 60
    scarce_slots: int = 3
    sim_epoch: str = "2025-03-03T00:00:00+00:00"


class Broker:
    """Holds all jobs and nodes and reacts to events.

    Attributes:
        clock: Shared simulated clock.
        provider: Cloud provider (fake in this project).
        cfg: Behaviour settings.
        jobs: Every job ever accepted, by id.
        nodes: Every node ever launched, by id (kept for cost history).
        queue: Ids of queued jobs. A dict is used as an ordered set:
            O(1) add and remove, and it keeps insertion order.
    """

    def __init__(self, provider: FakeProvider, clock: SimClock | None = None,
                 config: BrokerConfig | None = None) -> None:
        """Create a broker.

        Args:
            provider: Where nodes come from.
            clock: Simulated clock; a new one starting at 0 if omitted.
            config: Settings; defaults if omitted.
        """
        if config is not None and config.policy not in ("fair", "fifo"):
            raise ValueError(f"unknown policy {config.policy}")
        # `is not None`, not `or`: SimClock defines __len__, so a clock with
        # no events yet is falsy and `or` would silently replace it.
        self.clock = clock if clock is not None else SimClock()
        self.provider = provider
        self.cfg = config or BrokerConfig()
        self.jobs: dict[str, Job] = {}
        self.nodes: dict[str, Node] = {}
        self.queue: dict[str, None] = {}
        self.reaper = IdleReaper(self.clock, self.cfg.idle_timeout_s)
        self._by_key: dict[str, str] = {}        # idempotency key -> job id
        self._end_events: dict[str, Event] = {}  # job id -> its job_end event
        self.next_job_no = 1                     # plain int so it can be saved
        self._backoff_s = 0.0
        self._no_launch_until = -math.inf
        self._retry_event: Event | None = None

    # ------------------------------------------------------------------
    # Public operations (called by the API and by the replay)
    # ------------------------------------------------------------------

    def submit(self, team: str, gpus: int, estimated_minutes: int,
               priority: Priority | str = Priority.NORMAL,
               idempotency_key: str | None = None,
               sim_actual_minutes: float | None = None,
               sim_outcome: JobStatus | None = None) -> tuple[Job, bool]:
        """Accept a job and try to place it at once.

        Args:
            team: Submitting team.
            gpus: GPUs needed; must be 1, 2, 4 or 8.
            estimated_minutes: Team's estimate; must be positive.
            priority: ``"low"``, ``"normal"`` or ``"high"``.
            idempotency_key: Client key. Submitting the same key again
                returns the first job and creates nothing.
            sim_actual_minutes: Simulator only: real run time. If None,
                the job runs until ``complete`` or ``cancel`` is called.
            sim_outcome: Simulator only: final state when it ends.

        Returns:
            ``(job, created)``; ``created`` is False for a repeated key.

        Raises:
            ValueError: Invalid GPUs, estimate or priority.
        """
        if idempotency_key is not None and idempotency_key in self._by_key:
            return self.jobs[self._by_key[idempotency_key]], False
        if gpus not in ALLOWED_GPUS:
            raise ValueError(f"gpus must be one of {ALLOWED_GPUS}, got {gpus}")
        if estimated_minutes <= 0:
            raise ValueError("estimated_minutes must be positive")
        job = Job(id=f"j-{self.next_job_no:06d}", team=team, gpus=gpus,
                  estimated_minutes=estimated_minutes, priority=Priority(priority),
                  submitted_at=self.clock.now, idempotency_key=idempotency_key,
                  sim_actual_minutes=sim_actual_minutes, sim_outcome=sim_outcome)
        self.next_job_no += 1
        self.jobs[job.id] = job
        self.queue[job.id] = None
        if idempotency_key is not None:
            self._by_key[idempotency_key] = job.id
        self.schedule()
        return job, True

    def cancel(self, job_id: str) -> Job:
        """Cancel a queued or running job. Cancelling a finished job is a no-op.

        Raises:
            KeyError: Unknown job id.
        """
        job = self.jobs[job_id]
        if job.status == JobStatus.QUEUED:
            del self.queue[job.id]
            job.status = JobStatus.CANCELLED
            job.ended_at = self.clock.now
        elif job.status == JobStatus.RUNNING:
            self._finish(job, JobStatus.CANCELLED)
        return job

    def complete(self, job_id: str, succeeded: bool = True) -> Job:
        """Report that a running job ended (used when no simulated end exists).

        Raises:
            KeyError: Unknown job id.
            ValueError: The job is not running.
        """
        job = self.jobs[job_id]
        if job.status != JobStatus.RUNNING:
            raise ValueError(f"job {job_id} is {job.status.value}, not running")
        self._finish(job, JobStatus.SUCCEEDED if succeeded else JobStatus.FAILED)
        return job

    def advance_to(self, t: float) -> None:
        """Move simulated time forward to ``t``, handling events on the way."""
        self.clock.run_until(t, self.handle)

    def drain(self) -> None:
        """Handle events until none are left (end of a replay)."""
        while (t := self.clock.peek_time()) is not None:
            self.clock.run_until(t, self.handle)

    def attach_event(self, ev: Event) -> None:
        """Re-link an event loaded from storage to whoever owns it.

        Some events are remembered so they can be cancelled later (a job's
        end, a node's idle check, the backoff retry). After a restart the
        loaded events must be linked again, or cancelling would miss them.
        """
        self.clock.restore(ev)
        if ev.kind == "job_end":
            self._end_events[ev.payload["job_id"]] = ev
        elif ev.kind == "idle_check":
            self.reaper.attach(ev.payload["node_id"], ev)
        elif ev.kind == "retry":
            self._retry_event = ev

    # ------------------------------------------------------------------
    # Event handling
    # ------------------------------------------------------------------

    def handle(self, ev: Event) -> None:
        """Dispatch one event from the clock."""
        if ev.kind == "node_ready":
            node = self.nodes[ev.payload["node_id"]]
            if node.status == NodeStatus.BOOTING:
                node.status = NodeStatus.READY
                node.ready_at = self.clock.now
                # Empty until the pass below places jobs; if none fit, the
                # reaper's grace period starts now.
                self.reaper.node_became_idle(node)
                self.schedule()
        elif ev.kind == "node_failed":
            node = self.nodes[ev.payload["node_id"]]
            if node.status == NodeStatus.BOOTING:
                node.status = NodeStatus.FAILED
                node.ended_at = self.clock.now
                self.provider.node_failed(node.id)
                # Jobs that were promised this node are still queued; the
                # pass will find them another node.
                self.schedule()
        elif ev.kind == "job_end":
            job = self.jobs[ev.payload["job_id"]]
            if job.status == JobStatus.RUNNING:
                self._finish(job, job.sim_outcome or JobStatus.SUCCEEDED)
        elif ev.kind == "idle_check":
            node = self.nodes[ev.payload["node_id"]]
            if self.reaper.should_terminate(node, ev):
                self._terminate(node)
        elif ev.kind == "retry":
            self._retry_event = None
            self.schedule()
        else:
            raise ValueError(f"unknown event kind {ev.kind}")

    # ------------------------------------------------------------------
    # Scheduling pass
    # ------------------------------------------------------------------

    def schedule(self) -> None:
        """Try to place every queued job once, in policy order."""
        if not self.queue:
            return
        promised: dict[str, int] = defaultdict(int)  # booting node -> GPUs promised
        demand: dict[str, int] = defaultdict(int)    # team -> queued GPUs not yet covered
        for jid in self.queue:
            demand[self.jobs[jid].team] += self.jobs[jid].gpus
        queued_teams = set(demand)    # teams with work still waiting
        launches_blocked = False   # set once a starving job is waiting for a slot

        jobs = [self.jobs[jid] for jid in self.queue]
        picker = (FifoPicker(jobs) if self.cfg.policy == "fifo"
                  else FairPicker(jobs, self._gpus_in_use()))

        while (job := picker.next()) is not None:
            if self._place_now(job) or self._promise_booting(job, promised):
                picker.mark_served(job)
                demand[job.team] -= job.gpus
                continue
            if not launches_blocked:
                # Idle nodes of teams that still have queued work are kept for
                # them, unless that team is already better served than this
                # job's team. Without this, a team with a long queue keeps
                # reusing its own nodes and holds all 10 slots forever.
                me = picker.served_of(job.team)
                protected = {t for t in queued_teams if picker.served_of(t) <= me}
                node = self._try_launch(job, demand[job.team], protected)
                if node is not None:
                    promised[node.id] += job.gpus
                    picker.mark_served(job)
                    demand[job.team] -= job.gpus
                    continue
                if self.clock.now - job.submitted_at >= self.cfg.starvation_s:
                    launches_blocked = True
            if self.cfg.policy == "fifo":
                break   # no backfill: the first stuck job blocks the rest

    def _gpus_in_use(self) -> dict[str, int]:
        """GPUs taken by running jobs, per team."""
        used: dict[str, int] = defaultdict(int)
        for n in self.nodes.values():
            if n.alive:
                used[n.team] += n.used_gpus
        return used

    def _place_now(self, job: Job) -> bool:
        """Start ``job`` on the best-fitting ready node of its team, if any.

        Best fit = the node with the fewest free GPUs that still fits, so
        bigger holes stay open for bigger jobs.
        """
        fits = [n for n in self.nodes.values()
                if n.status == NodeStatus.READY and n.team == job.team
                and n.free_gpus >= job.gpus]
        if not fits:
            return False
        node = min(fits, key=lambda n: (n.free_gpus, n.id))
        self._start(job, node)
        return True

    def _promise_booting(self, job: Job, promised: dict[str, int]) -> bool:
        """Promise ``job`` spare capacity on a booting node of its team.

        This stops the broker from launching one node per queued job while
        nodes are still booting. Promises are rebuilt from scratch on every
        pass, so a failed node simply stops being counted.
        """
        fits = [n for n in self.nodes.values()
                if n.status == NodeStatus.BOOTING and n.team == job.team
                and n.total_gpus - promised[n.id] >= job.gpus]
        if not fits:
            return False
        node = min(fits, key=lambda n: (n.total_gpus - promised[n.id], n.id))
        promised[node.id] += job.gpus
        return True

    def _try_launch(self, job: Job, team_demand: int, protected_teams: set[str]) -> Node | None:
        """Launch a node for ``job``'s team if allowed.

        At the node limit, an idle node of an unprotected team is
        terminated first to free a slot.

        Returns:
            The new (booting) node, or None if no launch happened because
            of backoff, the node limit, or a provider failure.
        """
        if self.clock.now < self._no_launch_until:
            return None   # circuit open: do not call the provider at all
        if len(self.provider.alive) >= MAX_NODES:
            victim = self.reaper.pick_victim(self.nodes.values(), protected_teams)
            if victim is None:
                return None   # wait for a job to end; that event re-runs the pass
            self._terminate(victim)
        ntype = self._choose_type(job, team_demand)
        try:
            res = self.provider.launch_node(ntype.name, self.clock.now)
        except CapacityUnavailable:
            self._start_backoff()
            return None
        except TooManyNodes:
            return None
        self._backoff_s = 0.0
        node = Node(id=res.node_id, type_name=ntype.name, team=job.team,
                    launched_at=self.clock.now)
        self.nodes[node.id] = node
        self.clock.schedule(res.event_at, "node_ready" if res.will_be_ready else "node_failed",
                            node_id=node.id)
        return node

    def _choose_type(self, job: Job, team_demand: int) -> NodeType:
        """Pick the node type to launch.

        Normally the cheapest type that fits this one job (gpu-s is also
        the cheapest per GPU). When node slots run low, size the node for
        the team's whole uncovered demand (up to 8 GPUs) so the limited
        slots carry more work.
        """
        free_slots = MAX_NODES - len(self.provider.alive)
        if free_slots <= self.cfg.scarce_slots:
            return smallest_type_for(min(8, max(job.gpus, team_demand)))
        return smallest_type_for(job.gpus)

    def _start_backoff(self) -> None:
        """Double the wait after each capacity failure and schedule one retry."""
        self._backoff_s = (self.cfg.backoff_initial_s if self._backoff_s == 0
                           else min(self._backoff_s * 2, self.cfg.backoff_max_s))
        self._no_launch_until = self.clock.now + self._backoff_s
        if self._retry_event is None:
            self._retry_event = self.clock.schedule(self._no_launch_until, "retry")

    # ------------------------------------------------------------------
    # State changes
    # ------------------------------------------------------------------

    def _start(self, job: Job, node: Node) -> None:
        """Run ``job`` on ``node`` and schedule its simulated end."""
        del self.queue[job.id]
        job.status = JobStatus.RUNNING
        job.started_at = self.clock.now
        job.node_id = node.id
        node.used_gpus += job.gpus
        node.job_ids.add(job.id)
        self.reaper.node_became_busy(node)
        if job.sim_actual_minutes is not None:
            self._end_events[job.id] = self.clock.schedule_in(
                job.sim_actual_minutes * 60, "job_end", job_id=job.id)

    def _finish(self, job: Job, status: JobStatus) -> None:
        """End a running job, free its GPUs and re-run the pass."""
        ev = self._end_events.pop(job.id, None)
        if ev is not None:
            self.clock.cancel(ev)
        node = self.nodes[job.node_id]
        node.used_gpus -= job.gpus
        node.job_ids.discard(job.id)
        job.status = status
        job.ended_at = self.clock.now
        if not node.job_ids:
            self.reaper.node_became_idle(node)
        self.schedule()

    def _terminate(self, node: Node) -> None:
        """Give a node back to the provider; its billing stops now."""
        self.provider.terminate_node(node.id)
        node.status = NodeStatus.TERMINATED
        node.ended_at = self.clock.now
        self.reaper.forget(node)


# ----------------------------------------------------------------------
# Queue order policies
# ----------------------------------------------------------------------


class FifoPicker:
    """Hands out queued jobs strictly in submit order (the alternative policy)."""

    def __init__(self, jobs: list[Job]) -> None:
        self._jobs = sorted(jobs, key=lambda j: (j.submitted_at, j.id))
        self._i = 0

    def next(self) -> Job | None:
        """Next job to try, or None when every job has been tried once."""
        if self._i >= len(self._jobs):
            return None
        self._i += 1
        return self._jobs[self._i - 1]

    def mark_served(self, job: Job) -> None:
        """FIFO ignores who is served."""

    def served_of(self, team: str) -> int:
        """FIFO treats all teams alike, so every queued team is protected."""
        return 0


class FairPicker:
    """Hands out queued jobs so that teams take turns (fair share).

    Each team has its own list, sorted by priority then age. ``next``
    always picks from the team with the fewest GPUs in use, counting the
    GPUs given out earlier in this same pass. So when the vision team
    submits 166 jobs at once, the other teams' jobs are still tried early
    instead of after all 166.

    Data structures: one list per team used as a stack (best job at the
    end, so ``pop()`` is O(1)), and a dict of GPUs served per team.
    Picking a team is O(number of teams), which is tiny.
    """

    def __init__(self, jobs: list[Job], gpus_in_use: dict[str, int]) -> None:
        self._per_team: dict[str, list[Job]] = defaultdict(list)
        for j in jobs:
            self._per_team[j.team].append(j)
        for lst in self._per_team.values():
            # Worst first, so the best job sits at the end for pop().
            lst.sort(key=lambda j: (j.priority.rank, j.submitted_at, j.id), reverse=True)
        self._served: dict[str, int] = defaultdict(int, gpus_in_use)

    def next(self) -> Job | None:
        """Best job of the least-served team, or None when all were tried."""
        if not self._per_team:
            return None
        # Ties between equally served teams go to the better head job
        # (priority, then age), then to the team name for determinism.
        team = min(self._per_team, key=lambda t: (
            self._served[t], self._per_team[t][-1].priority.rank,
            self._per_team[t][-1].submitted_at, t))
        job = self._per_team[team].pop()
        if not self._per_team[team]:
            del self._per_team[team]
        return job

    def mark_served(self, job: Job) -> None:
        """Count GPUs just given to ``job``'s team, so other teams go next."""
        self._served[job.team] += job.gpus

    def served_of(self, team: str) -> int:
        """GPUs in use by ``team``, including those given out in this pass."""
        return self._served[team]
