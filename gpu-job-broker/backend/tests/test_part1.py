"""Part 1 tests: models, clock, provider."""
import pytest

from broker.clock import SimClock
from broker.models import Node, smallest_type_for
from broker.provider import CapacityUnavailable, FakeProvider, ProviderConfig, TooManyNodes


def test_smallest_type_is_cheapest_fit():
    """Each GPU count maps to the cheapest node that fits; 16 GPUs fits none."""
    assert smallest_type_for(1).name == "gpu-s"
    assert smallest_type_for(2).name == "gpu-m"
    assert smallest_type_for(4).name == "gpu-m"
    assert smallest_type_for(8).name == "gpu-l"
    with pytest.raises(ValueError):
        smallest_type_for(16)


def test_node_free_gpus():
    """free_gpus is total minus GPUs taken by running jobs."""
    n = Node("n1", "gpu-m", "vision", launched_at=0)
    n.used_gpus = 3
    assert n.free_gpus == 1


def test_clock_runs_in_time_order_and_jumps():
    """Events run by time, ties in schedule order, and the clock jumps to t."""
    c = SimClock()
    seen = []
    c.schedule(300, "b")
    c.schedule(100, "a")
    c.schedule(300, "c")          # same time as b: runs after b
    c.run_until(1000, lambda e: seen.append((e.time, e.kind)))
    assert seen == [(100, "a"), (300, "b"), (300, "c")]
    assert c.now == 1000


def test_clock_cancel_and_chained_events():
    """Cancelled events are skipped; events added by a handler still run."""
    c = SimClock()
    ev = c.schedule(50, "x")
    c.cancel(ev)
    seen = []

    def handle(e):
        seen.append(e.kind)
        if e.kind == "first":
            c.schedule_in(10, "second")   # handler adds a new event

    c.schedule(20, "first")
    c.run_until(100, handle)
    assert seen == ["first", "second"]


def test_provider_boot_time_and_limit():
    """Boot takes 4-8 minutes and the 10-node limit is enforced and freed."""
    p = FakeProvider(seed=1, config=ProviderConfig(outage_start_prob=0, never_ready_prob=0))
    r = p.launch_node("gpu-s", now=0)
    assert r.will_be_ready and 240 <= r.event_at <= 480
    for _ in range(9):
        p.launch_node("gpu-s", now=0)
    with pytest.raises(TooManyNodes):
        p.launch_node("gpu-s", now=0)
    p.terminate_node(r.node_id)
    p.launch_node("gpu-s", now=0)     # a slot is free again


def test_provider_failures_come_in_bursts():
    """One failure opens an outage window; launches fail until it ends."""
    p = FakeProvider(seed=7, config=ProviderConfig(outage_start_prob=1.0,
                                                   outage_min_s=600, outage_max_s=600))
    with pytest.raises(CapacityUnavailable):
        p.launch_node("gpu-s", now=0)           # starts a 10-minute outage
    p.cfg.outage_start_prob = 0
    with pytest.raises(CapacityUnavailable):
        p.launch_node("gpu-s", now=300)         # still inside the outage
    p.launch_node("gpu-s", now=601)             # outage over


def test_provider_is_deterministic():
    """The same seed gives exactly the same sequence of results."""
    def run():
        p = FakeProvider(seed=3)
        out = []
        for t in range(0, 3000, 60):
            try:
                r = p.launch_node("gpu-s", t)
                out.append(r.event_at)
                p.terminate_node(r.node_id)
            except (CapacityUnavailable, TooManyNodes) as e:
                out.append(type(e).__name__)
        return out
    assert run() == run()
