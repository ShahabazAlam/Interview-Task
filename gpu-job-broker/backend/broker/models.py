"""Data model for the Job Broker: jobs, nodes and node types.

This module holds only the *shape* of the data and a few small derived
properties. It contains no scheduling or billing logic, so every other
module can import it without creating import cycles.

Times are stored as floats of simulated seconds since the start of the
run (see ``clock.py``). Keeping one plain number for time makes
arithmetic, sorting and saving to SQLite trivial.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum


# --------------------------------------------------------------------------
# Enums
# --------------------------------------------------------------------------
# All enums subclass ``str`` so they serialise to JSON and SQLite as plain
# text ("high", "queued", ...) with no extra conversion code.


class Priority(str, Enum):
    """Priority a team chooses when submitting a job."""

    LOW = "low"
    NORMAL = "normal"
    HIGH = "high"

    @property
    def rank(self) -> int:
        """Sort rank for the queue: a smaller number is served first.

        Returns:
            0 for high, 1 for normal, 2 for low.
        """
        return {"high": 0, "normal": 1, "low": 2}[self.value]


class JobStatus(str, Enum):
    """Lifecycle of a job: queued -> running -> succeeded | failed | cancelled."""

    QUEUED = "queued"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    CANCELLED = "cancelled"

    @property
    def is_final(self) -> bool:
        """True once the job can no longer change state."""
        return self in (JobStatus.SUCCEEDED, JobStatus.FAILED, JobStatus.CANCELLED)


class NodeStatus(str, Enum):
    """Lifecycle of a rented node."""

    BOOTING = "booting"        # launched and billing, but not usable yet
    READY = "ready"            # can run jobs
    TERMINATED = "terminated"  # given back to the provider; billing stopped
    FAILED = "failed"          # never became ready; provider gave up


# --------------------------------------------------------------------------
# Provider facts (fixed by the exercise)
# --------------------------------------------------------------------------


@dataclass(frozen=True)
class NodeType:
    """A kind of node the provider rents out.

    Attributes:
        name: Provider name, e.g. ``"gpu-m"``.
        gpus: Number of GPUs on one node of this type.
        price_per_hour: On-demand price for one node for one hour.
    """

    name: str
    gpus: int
    price_per_hour: float


# Ordered smallest first on purpose: price grows with size, so the first
# type that fits a job is also the cheapest one that fits.
NODE_TYPES: list[NodeType] = [
    NodeType("gpu-s", 1, 1.00),
    NodeType("gpu-m", 4, 4.50),
    NodeType("gpu-l", 8, 8.50),
]
NODE_TYPE_BY_NAME: dict[str, NodeType] = {t.name: t for t in NODE_TYPES}

ALLOWED_GPUS = (1, 2, 4, 8)      # a job may ask only for these counts
MIN_BILLED_SECONDS = 10 * 60     # every node is billed at least 10 minutes
MAX_NODES = 10                   # nodes alive (booting or ready) at once


def smallest_type_for(gpus: int) -> NodeType:
    """Return the cheapest node type that has at least ``gpus`` GPUs.

    Args:
        gpus: GPUs the job needs.

    Returns:
        The smallest (and therefore cheapest) fitting ``NodeType``.

    Raises:
        ValueError: If no node type is big enough, e.g. 16 GPUs. A job
            runs on one node only, so such a job can never be placed.
    """
    for t in NODE_TYPES:
        if t.gpus >= gpus:
            return t
    raise ValueError(f"no node type has {gpus} GPUs")


# --------------------------------------------------------------------------
# Entities
# --------------------------------------------------------------------------


@dataclass
class Job:
    """One unit of work submitted by a team.

    Attributes:
        id: Broker-assigned id, e.g. ``"j-000123"``.
        team: Team that submitted and pays for the job.
        gpus: GPUs requested (1, 2, 4 or 8).
        estimated_minutes: The team's own estimate. This is the only
            duration the scheduler is allowed to use.
        priority: Low, normal or high.
        submitted_at: Simulated time the job was accepted.
        status: Current lifecycle state.
        idempotency_key: Client-supplied key; a second submit with the
            same key returns this job instead of creating a new one.
        node_id: Node the job runs (or ran) on, once placed.
        started_at: Simulated time the job started running.
        ended_at: Simulated time the job reached a final state.
        sim_actual_minutes: How long the job really runs. Known only to
            the simulator (from the trace) and never read by the
            scheduler, which must decide from the estimate alone.
        sim_outcome: Final state the simulator applies when the job ends
            (succeeded, failed or cancelled), taken from the trace.
    """

    id: str
    team: str
    gpus: int
    estimated_minutes: int
    priority: Priority
    submitted_at: float
    status: JobStatus = JobStatus.QUEUED
    idempotency_key: str | None = None
    node_id: str | None = None
    started_at: float | None = None
    ended_at: float | None = None
    sim_actual_minutes: float | None = None
    sim_outcome: JobStatus | None = None

    @property
    def wait_seconds(self) -> float | None:
        """Time spent queued before starting, or None if it never started."""
        if self.started_at is None:
            return None
        return self.started_at - self.submitted_at


@dataclass
class Node:
    """A rented machine, from launch until it is given back.

    Attributes:
        id: Provider-assigned id, e.g. ``"n-0007"``.
        type_name: Key into ``NODE_TYPE_BY_NAME``.
        team: The only team allowed on this node. This enforces the
            security rule that two teams' jobs never share a machine,
            and it makes idle-cost attribution unambiguous.
        launched_at: Simulated launch time. Billing starts here, not at
            ``ready_at``, because the provider bills boot time too.
        status: Current lifecycle state.
        ready_at: When the node became usable, if it did.
        ended_at: When billing stopped (terminated or failed).
        used_gpus: GPUs taken by running jobs.
        job_ids: Ids of jobs currently running on this node.
        idle_since: When the node last became empty; None while busy.
            The idle reaper uses this to decide when to terminate.
    """

    id: str
    type_name: str
    team: str
    launched_at: float
    status: NodeStatus = NodeStatus.BOOTING
    ready_at: float | None = None
    ended_at: float | None = None
    used_gpus: int = 0
    job_ids: set[str] = field(default_factory=set)
    idle_since: float | None = None

    @property
    def type(self) -> NodeType:
        """The ``NodeType`` of this node (GPUs and price)."""
        return NODE_TYPE_BY_NAME[self.type_name]

    @property
    def total_gpus(self) -> int:
        """GPUs the node has in total."""
        return self.type.gpus

    @property
    def free_gpus(self) -> int:
        """GPUs not taken by running jobs."""
        return self.total_gpus - self.used_gpus

    @property
    def alive(self) -> bool:
        """True while the node is billing (booting or ready)."""
        return self.status in (NodeStatus.BOOTING, NodeStatus.READY)
