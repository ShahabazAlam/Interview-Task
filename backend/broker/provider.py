"""Fake cloud provider that behaves like the one in the exercise.

Behaviour modelled:
    * ``launch_node`` can raise ``CapacityUnavailable``. Real outages come
      in bursts, so failures are modelled as an *outage window*: one
      unlucky launch opens a window of 5-30 minutes during which every
      launch fails.
    * A node becomes ready 4-8 minutes after launch, except about 3% that
      never do; for those the provider reports failure after 15 minutes.
    * At most ``MAX_NODES`` nodes are alive at once.
    * Billing starts at launch. The broker records ``launched_at`` itself,
      so the provider keeps no money state.

Design choice: the provider never touches the clock. ``launch_node``
returns *when* the node will be ready (or fail), and the broker schedules
that as an event. So a launch never blocks the scheduler, which is also
how a real asynchronous cloud API should be used, and the provider can be
tested on its own with plain numbers.

All randomness comes from one seeded ``random.Random``: the same seed
gives exactly the same run, which keeps replays and tests reproducible.
"""
from __future__ import annotations

import random
from dataclasses import dataclass

from .models import MAX_NODES, NODE_TYPE_BY_NAME


class CapacityUnavailable(Exception):
    """The provider has no node of this type to give right now."""


class TooManyNodes(Exception):
    """The account limit of alive nodes (``MAX_NODES``) is reached."""


@dataclass
class LaunchResult:
    """What the provider promises after a successful launch call.

    Attributes:
        node_id: Id of the new node; it is billing from now on.
        will_be_ready: False for the ~3% of nodes that never come up.
        event_at: Simulated time the node becomes ready, or, if
            ``will_be_ready`` is False, the time failure is reported.
    """

    node_id: str
    will_be_ready: bool
    event_at: float


@dataclass
class ProviderConfig:
    """Tunable numbers for the fake provider. Defaults follow the exercise.

    Attributes:
        boot_min_s: Shortest boot time.
        boot_max_s: Longest boot time.
        never_ready_prob: Share of launches that never become ready.
        never_ready_report_s: Delay before such a failure is reported.
        outage_start_prob: Chance that a launch opens an outage window.
            Small, because once a window opens, many launches fail.
        outage_min_s: Shortest outage window.
        outage_max_s: Longest outage window.
    """

    boot_min_s: float = 4 * 60
    boot_max_s: float = 8 * 60
    never_ready_prob: float = 0.03
    never_ready_report_s: float = 15 * 60
    outage_start_prob: float = 0.02
    outage_min_s: float = 5 * 60
    outage_max_s: float = 30 * 60


class FakeProvider:
    """In-memory stand-in for the cloud API.

    Attributes:
        alive: Ids of nodes currently billing at the provider.
        outage_until: Simulated time the current outage ends (-1 if none).
        launches: Launch calls received (for stats).
        capacity_failures: Launch calls refused for capacity (for stats).
    """

    def __init__(self, seed: int = 42, config: ProviderConfig | None = None) -> None:
        """Create a provider.

        Args:
            seed: Seed for all randomness; same seed, same run.
            config: Behaviour numbers; defaults follow the exercise.
        """
        self.rng = random.Random(seed)
        self.cfg = config or ProviderConfig()
        self.next_id = 1   # plain int so it can be saved
        self.alive: set[str] = set()
        self.outage_until: float = -1.0
        self.launches = 0
        self.capacity_failures = 0

    def launch_node(self, type_name: str, now: float) -> LaunchResult:
        """Ask for a new node. Billing starts immediately if it succeeds.

        Args:
            type_name: One of ``"gpu-s"``, ``"gpu-m"``, ``"gpu-l"``.
            now: Current simulated time (the provider has no clock).

        Returns:
            When the node will be ready, or when it will be reported failed.

        Raises:
            ValueError: Unknown node type.
            TooManyNodes: ``MAX_NODES`` nodes are already alive.
            CapacityUnavailable: The provider is in an outage window, or
                this call just started one.
        """
        if type_name not in NODE_TYPE_BY_NAME:
            raise ValueError(f"unknown node type {type_name}")
        if len(self.alive) >= MAX_NODES:
            raise TooManyNodes()

        self.launches += 1

        # Inside an outage window every launch fails: this is the "burst".
        if now < self.outage_until:
            self.capacity_failures += 1
            raise CapacityUnavailable(type_name)

        # Occasionally a launch opens a new outage window.
        if self.rng.random() < self.cfg.outage_start_prob:
            self.outage_until = now + self.rng.uniform(
                self.cfg.outage_min_s, self.cfg.outage_max_s)
            self.capacity_failures += 1
            raise CapacityUnavailable(type_name)

        node_id = f"n-{self.next_id:04d}"
        self.next_id += 1
        self.alive.add(node_id)

        # About 3% of nodes never become ready. They still bill until the
        # provider reports the failure, which the broker must account for.
        if self.rng.random() < self.cfg.never_ready_prob:
            return LaunchResult(node_id, False, now + self.cfg.never_ready_report_s)

        boot = self.rng.uniform(self.cfg.boot_min_s, self.cfg.boot_max_s)
        return LaunchResult(node_id, True, now + boot)

    def state(self) -> dict:
        """Everything needed to rebuild this provider after a restart.

        In real life the cloud keeps running while our service is down.
        Here the fake provider lives in our process, so its state (which
        nodes are alive, the outage window, even the random generator)
        is saved with ours. After a restart the nodes are still alive and
        billing, as the exercise requires.
        """
        version, internal, gauss = self.rng.getstate()
        return {"rng": [version, list(internal), gauss], "next_id": self.next_id,
                "alive": sorted(self.alive), "outage_until": self.outage_until,
                "launches": self.launches, "capacity_failures": self.capacity_failures,
                "config": vars(self.cfg)}

    @classmethod
    def from_state(cls, st: dict) -> "FakeProvider":
        """Rebuild a provider saved with ``state``."""
        p = cls(config=ProviderConfig(**st["config"]))
        version, internal, gauss = st["rng"]
        p.rng.setstate((version, tuple(internal), gauss))
        p.next_id = st["next_id"]
        p.alive = set(st["alive"])
        p.outage_until = st["outage_until"]
        p.launches = st["launches"]
        p.capacity_failures = st["capacity_failures"]
        return p

    def terminate_node(self, node_id: str) -> None:
        """Give a node back; billing stops.

        Idempotent: terminating an unknown or already-terminated node is a
        no-op, so a retry after a crash can never fail.
        """
        self.alive.discard(node_id)

    def node_failed(self, node_id: str) -> None:
        """Forget a never-ready node once its failure has been reported."""
        self.alive.discard(node_id)
