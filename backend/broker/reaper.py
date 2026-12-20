"""Idle reaper: give back nodes that have had no running job for a while.

Why not terminate the moment a node empties?
    * A new node takes 4-8 minutes to boot and is billed while booting,
      so if another job of the same team arrives soon, keeping the node
      is both faster and cheaper than launching a new one.
    * Every node is billed for at least 10 minutes anyway, so killing a
      node that has run for 3 minutes saves nothing.

So an empty node gets a grace period (``idle_timeout_s``, configurable).
If it is still empty when the grace period ends, it is terminated.

How it works without polling:
    When a node empties, the reaper schedules one ``idle_check`` event
    at ``now + timeout``. If a job lands on the node before then, that
    event is cancelled. The event also carries the ``idle_since`` value
    it was created for, so a stale check (the node went busy and idle
    again in between) is recognised and ignored.

The reaper only decides; the broker does the actual terminate call, so
all provider calls stay in one place.
"""
from __future__ import annotations

from typing import Iterable

from .clock import Event, SimClock
from .models import Node, NodeStatus


class IdleReaper:
    """Tracks idle nodes and decides which ones to terminate.

    Attributes:
        timeout_s: Grace period an empty node is kept alive.
    """

    def __init__(self, clock: SimClock, timeout_s: float) -> None:
        """Create a reaper.

        Args:
            clock: Shared simulated clock used to schedule idle checks.
            timeout_s: Grace period in seconds (the "N minutes").
        """
        self.clock = clock
        self.timeout_s = timeout_s
        self._checks: dict[str, Event] = {}   # node id -> pending idle_check

    def node_became_idle(self, node: Node) -> None:
        """Start the grace period for a node that just emptied (or booted).

        Args:
            node: A ready node with no running jobs.
        """
        self._cancel_check(node.id)
        node.idle_since = self.clock.now
        self._checks[node.id] = self.clock.schedule_in(
            self.timeout_s, "idle_check", node_id=node.id, idle_since=node.idle_since)

    def node_became_busy(self, node: Node) -> None:
        """Stop the grace period because a job started on the node."""
        self._cancel_check(node.id)
        node.idle_since = None

    def forget(self, node: Node) -> None:
        """Drop any pending check for a node that is gone."""
        self._cancel_check(node.id)
        node.idle_since = None

    def should_terminate(self, node: Node, ev: Event) -> bool:
        """Decide whether an ``idle_check`` event should end its node.

        Args:
            node: The node the event refers to.
            ev: The ``idle_check`` event being handled.

        Returns:
            True only if the node is still ready, still empty, and has
            been empty continuously since the check was scheduled.
        """
        self._checks.pop(node.id, None)
        return (node.status == NodeStatus.READY
                and not node.job_ids
                and node.idle_since is not None
                and node.idle_since == ev.payload["idle_since"])

    @staticmethod
    def pick_victim(nodes: Iterable[Node], protected_teams: set[str]) -> Node | None:
        """Choose an idle node to terminate early to free a node slot.

        Used when the 10-node limit is reached and a queued job needs a
        new node: an idle node is costing money and blocking that job.

        Args:
            nodes: All known nodes.
            protected_teams: Teams that still have queued jobs. Their idle
                nodes are kept, because those jobs may be about to use them.

        Returns:
            The node idle the longest, or None if no node qualifies.
        """
        idle = [n for n in nodes
                if n.status == NodeStatus.READY and not n.job_ids
                and n.idle_since is not None and n.team not in protected_teams]
        return min(idle, key=lambda n: (n.idle_since, n.id), default=None)

    def attach(self, node_id: str, ev: Event) -> None:
        """Re-link an idle_check event loaded from storage after a restart."""
        self._checks[node_id] = ev

    def _cancel_check(self, node_id: str) -> None:
        ev = self._checks.pop(node_id, None)
        if ev is not None:
            self.clock.cancel(ev)
