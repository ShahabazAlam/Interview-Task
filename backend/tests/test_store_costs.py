"""Part 3 tests: restart safety and the cost report."""
import pytest

from broker.costs import cost_report
from broker.models import JobStatus, NodeStatus
from broker.provider import FakeProvider, ProviderConfig
from broker.scheduler import Broker, BrokerConfig
from broker.store import Store

MIN = 60
HOUR = 3600


def workload():
    """A mix of teams, sizes and priorities, submitted over two hours."""
    return [(i * 7 * MIN, t, g, est, pr, act)
            for i, (t, g, est, pr, act) in enumerate([
                ("vision", 1, 30, "normal", 25), ("speech", 8, 60, "high", 90),
                ("vision", 2, 60, "low", 70), ("nlp", 4, 45, "high", 40),
                ("vision", 1, 15, "normal", 12), ("forecast", 2, 90, "normal", 100),
                ("nlp", 1, 30, "normal", 35), ("speech", 4, 60, "low", 20),
                ("vision", 4, 30, "high", 33), ("forecast", 1, 15, "low", 9),
            ] * 2)]


def fingerprint(b):
    """Everything observable about a run, to compare two runs exactly."""
    return ([(j.id, j.status, j.node_id, j.started_at, j.ended_at) for j in b.jobs.values()],
            [(n.id, n.type_name, n.team, n.status, n.launched_at, n.ended_at)
             for n in b.nodes.values()])


def test_restart_gives_exactly_the_same_run(tmp_path):
    """Stop and restart mid-run: the result equals a run that never stopped."""
    def submit_all(b, items):
        for t, team, g, est, pr, act in items:
            b.advance_to(t)
            b.submit(team, g, est, pr, idempotency_key=f"k{t}", sim_actual_minutes=act)

    items = workload()
    straight = Broker(FakeProvider(seed=9))
    submit_all(straight, items)
    straight.drain()

    half = len(items) // 2
    first = Broker(FakeProvider(seed=9))
    submit_all(first, items[:half])
    first.advance_to(items[half][0] - 1)
    db = tmp_path / "broker.db"
    Store(db).save(first)
    del first                                  # the service "stops"

    second = Store(db).load()                  # ... and starts again
    assert second is not None
    assert second.clock.now == items[half][0] - 1   # time resumes where it stopped
    submit_all(second, items[half:])
    second.drain()
    assert fingerprint(second) == fingerprint(straight)


def test_restart_keeps_nodes_billing_and_idempotency(tmp_path):
    """After restart, alive nodes are still alive and a repeated key is still caught."""
    b = Broker(FakeProvider(seed=1))
    job, _ = b.submit("nlp", 4, 60, idempotency_key="same", sim_actual_minutes=120)
    b.advance_to(30 * MIN)
    db = tmp_path / "b.db"
    Store(db).save(b)

    r = Store(db).load()
    node = r.nodes[job.node_id]
    assert node.status == NodeStatus.READY and node.id in r.provider.alive
    again, created = r.submit("nlp", 4, 60, idempotency_key="same")
    assert not created and again.id == job.id
    r.advance_to(10 * HOUR)
    assert r.jobs[job.id].status == JobStatus.SUCCEEDED
    assert r.nodes[job.node_id].status == NodeStatus.TERMINATED   # reaper survived restart


def test_empty_database_loads_as_none(tmp_path):
    """First start: nothing saved yet."""
    assert Store(tmp_path / "new.db").load() is None


def quiet_broker():
    p = FakeProvider(seed=1, config=ProviderConfig(outage_start_prob=0, never_ready_prob=0,
                                                   boot_min_s=5 * MIN, boot_max_s=5 * MIN))
    return Broker(p, config=BrokerConfig(idle_timeout_s=10 * MIN))


def test_cost_splits_busy_and_idle_and_charges_the_team():
    """A 1-GPU job on gpu-s: boot + idle are idle cost, run time is busy cost."""
    b = quiet_broker()
    b.submit("forecast", 1, 60, sim_actual_minutes=60)
    b.drain()   # boot 5 min, run 60 min, idle 10 min, then terminated
    rep = cost_report(b, 0, 10 * HOUR)
    row = rep["teams"][0]
    assert row["team"] == "forecast" and row["nodes"] == 1
    assert row["gpu_hours"] == pytest.approx(1.0)
    assert row["busy_cost"] == pytest.approx(1.00)              # 1 h x $1.00
    assert row["total_cost"] == pytest.approx(75 / 60 * 1.00)   # 75 min billed
    assert row["idle_cost"] == pytest.approx(15 / 60 * 1.00)    # boot + idle


def test_ten_minute_minimum_is_billed():
    """A node that lives 2 minutes is still billed 10 minutes."""
    b = quiet_broker()
    job, _ = b.submit("nlp", 8, 15)          # no simulated end
    b.cancel(job.id)                         # cancelled while booting
    node = next(iter(b.nodes.values()))
    b.advance_to(2 * MIN)
    b._terminate(node)                       # given back after 2 minutes
    rep = cost_report(b, 0, HOUR)
    assert rep["total"]["total_cost"] == pytest.approx(10 / 60 * 8.50)


def test_partly_used_node_counts_unused_gpus_as_idle():
    """One 2-GPU job on a 4-GPU node: half the run time is idle cost."""
    b = quiet_broker()
    b.submit("vision", 2, 60, sim_actual_minutes=60)
    b.drain()
    row = cost_report(b, 0, 10 * HOUR)["teams"][0]
    assert row["busy_cost"] == pytest.approx(4.50 / 2)          # half the node for 1 h


def test_window_counts_only_the_overlap():
    """A window covering half the job's run counts half its GPU-hours."""
    b = quiet_broker()
    job, _ = b.submit("forecast", 1, 60, sim_actual_minutes=60)
    b.drain()
    mid = job.started_at + 30 * MIN
    rep = cost_report(b, mid, 10 * HOUR)
    assert rep["teams"][0]["gpu_hours"] == pytest.approx(0.5)
