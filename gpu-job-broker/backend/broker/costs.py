"""Cost report: GPU-hours and money per team for a time window.

Billing rules (from the exercise)
    A node is billed per second from launch until it is given back, with
    a 10-minute minimum. Boot time and idle time are billed like any
    other time. A node that never became ready is billed until the
    provider reports the failure.

Who pays for what
    Every node belongs to one team (the security rule), so the whole bill
    of a node goes to that team: busy time, boot time and idle time.

    Why charge idle time to the team rather than spread it over everyone:
    the node was launched for that team's queue and kept for that team's
    next jobs, so the team is the one that benefits from the idle grace
    period. Charging it to them answers Finance's "who is accountable?"
    directly, and the report shows idle cost separately so it is visible
    rather than hidden in an overhead line.

    The split per node is:
        busy_cost = sum over its jobs of (job GPUs / node GPUs) x price x hours
        idle_cost = node cost - busy_cost
    So idle_cost covers boot time, empty time, and GPUs left unused on a
    partly filled node.

Window
    Only the part of each node's billed time (and each job's run time)
    that falls inside [start, end) is counted. Nodes still alive are
    billed up to the current simulated time.
"""
from __future__ import annotations

from collections import defaultdict

from .models import MIN_BILLED_SECONDS, Node
from .scheduler import Broker


def billed_interval(node: Node, now: float) -> tuple[float, float]:
    """The time span a node is billed for.

    Args:
        node: The node.
        now: Current simulated time (used for nodes still alive).

    Returns:
        ``(start, end)`` in simulated seconds. For an ended node, ``end``
        is at least ``launched_at + 10 minutes`` (the minimum charge).
    """
    start = node.launched_at
    if node.ended_at is None:
        return start, now
    return start, max(node.ended_at, start + MIN_BILLED_SECONDS)


def _overlap(a0: float, a1: float, b0: float, b1: float) -> float:
    """Length of the overlap of [a0, a1) and [b0, b1), or 0."""
    return max(0.0, min(a1, b1) - max(a0, b0))


def cost_report(b: Broker, start: float, end: float) -> dict:
    """GPU-hours and cost per team for the window [start, end).

    Args:
        b: The broker (source of jobs, nodes and current time).
        start: Window start, simulated seconds.
        end: Window end, simulated seconds.

    Returns:
        ``{"start", "end", "teams": [...], "total": {...}}``. Each team row
        has ``jobs`` (submitted in the window), ``gpu_hours``,
        ``busy_cost``, ``idle_cost``, ``total_cost`` and ``nodes`` (nodes
        billed in the window). Teams are sorted by total cost, highest first.
    """
    now = b.clock.now
    jobs_by_node: dict[str, list] = defaultdict(list)
    for j in b.jobs.values():
        if j.node_id is not None and j.started_at is not None:
            jobs_by_node[j.node_id].append(j)

    rows: dict[str, dict] = defaultdict(lambda: {
        "jobs": 0, "gpu_hours": 0.0, "busy_cost": 0.0, "idle_cost": 0.0,
        "total_cost": 0.0, "nodes": 0})

    for j in b.jobs.values():
        if start <= j.submitted_at < end:
            rows[j.team]["jobs"] += 1

    for n in b.nodes.values():
        s, e = billed_interval(n, now)
        billed = _overlap(s, e, start, end)
        if billed <= 0:
            continue
        price_per_s = n.type.price_per_hour / 3600
        node_cost = billed * price_per_s
        busy = 0.0
        for j in jobs_by_node[n.id]:
            ran = _overlap(j.started_at, j.ended_at if j.ended_at is not None else now, start, end)
            rows[j.team]["gpu_hours"] += ran * j.gpus / 3600
            busy += ran * price_per_s * j.gpus / n.total_gpus
        r = rows[n.team]
        r["nodes"] += 1
        r["total_cost"] += node_cost
        r["busy_cost"] += busy
        r["idle_cost"] += node_cost - busy

    teams = [{"team": t, **v} for t, v in rows.items()]
    teams.sort(key=lambda r: (-r["total_cost"], r["team"]))
    total = {k: sum(r[k] for r in teams)
             for k in ("jobs", "gpu_hours", "busy_cost", "idle_cost", "total_cost", "nodes")}
    total["idle_share"] = total["idle_cost"] / total["total_cost"] if total["total_cost"] else 0.0
    return {"start": start, "end": end, "teams": teams, "total": total}
