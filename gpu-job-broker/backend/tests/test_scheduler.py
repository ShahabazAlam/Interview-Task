"""Part 2 tests: placement, security, idempotency, reaper, failures, fairness."""
import pytest

from broker.models import JobStatus, NodeStatus
from broker.provider import FakeProvider, ProviderConfig
from broker.scheduler import Broker, BrokerConfig

MIN = 60


def calm_provider(**kw):
    """A provider with no outages and no never-ready nodes, unless asked."""
    cfg = dict(outage_start_prob=0.0, never_ready_prob=0.0)
    cfg.update(kw)
    return FakeProvider(seed=1, config=ProviderConfig(**cfg))


def make(**cfg):
    return Broker(calm_provider(), config=BrokerConfig(**cfg))


def test_job_waits_for_boot_then_runs():
    """A job with no node launches one and starts when it is ready (4-8 min)."""
    b = make()
    job, created = b.submit("vision", 2, 30, sim_actual_minutes=20)
    assert created and job.status == JobStatus.QUEUED
    b.advance_to(9 * MIN)
    assert job.status == JobStatus.RUNNING
    assert 4 * MIN <= job.wait_seconds <= 8 * MIN
    assert b.nodes[job.node_id].type_name == "gpu-m"   # cheapest that fits 2


def test_same_key_does_not_create_two_jobs():
    """Idempotency: a repeated client key returns the first job."""
    b = make()
    j1, c1 = b.submit("nlp", 1, 15, idempotency_key="abc")
    j2, c2 = b.submit("nlp", 1, 15, idempotency_key="abc")
    assert (c1, c2) == (True, False) and j1 is j2 and len(b.jobs) == 1


@pytest.mark.parametrize("gpus", [0, 3, 16])
def test_invalid_gpu_count_is_rejected(gpus):
    """Only 1, 2, 4 or 8 GPUs are accepted."""
    with pytest.raises(ValueError):
        make().submit("nlp", gpus, 15)


def test_jobs_share_a_booting_node_instead_of_launching_more():
    """Two 2-GPU jobs of one team share one 4-GPU node; no extra launch."""
    b = make()
    j1, _ = b.submit("vision", 2, 30, sim_actual_minutes=60)
    j2, _ = b.submit("vision", 2, 30, sim_actual_minutes=60)
    b.advance_to(10 * MIN)
    assert len(b.nodes) == 1 and j1.node_id == j2.node_id


def test_teams_never_share_a_node():
    """Security: another team's job gets its own node even if GPUs are free."""
    b = make()
    a, _ = b.submit("vision", 1, 30, sim_actual_minutes=60)
    b.advance_to(10 * MIN)
    c, _ = b.submit("speech", 1, 30, sim_actual_minutes=60)
    b.advance_to(20 * MIN)
    assert a.node_id != c.node_id
    assert b.nodes[c.node_id].team == "speech"


def test_idle_node_is_reaped_after_timeout_not_before():
    """A node empty for more than N minutes is terminated; not earlier."""
    b = make(idle_timeout_s=10 * MIN)
    job, _ = b.submit("forecast", 1, 15, sim_actual_minutes=15)
    b.advance_to(10 * MIN)
    node = b.nodes[job.node_id]
    end = job.started_at + 15 * MIN
    b.advance_to(end + 9 * MIN)
    assert node.status == NodeStatus.READY
    b.advance_to(end + 11 * MIN)
    assert node.status == NodeStatus.TERMINATED and node.ended_at == pytest.approx(end + 10 * MIN)


def test_idle_node_is_reused_by_next_job():
    """A job arriving during the grace period reuses the idle node."""
    b = make()
    j1, _ = b.submit("forecast", 1, 15, sim_actual_minutes=15)
    b.advance_to(j1.submitted_at + 30 * MIN)
    j2, _ = b.submit("forecast", 1, 15, sim_actual_minutes=15)
    assert j2.status == JobStatus.RUNNING and j2.node_id == j1.node_id and j2.wait_seconds == 0


def test_cancel_queued_and_running():
    """Cancel works while queued and while running; running cancel frees the node."""
    b = make()
    q, _ = b.submit("nlp", 1, 15, sim_actual_minutes=30)
    b.cancel(q.id)
    assert q.status == JobStatus.CANCELLED and q.id not in b.queue
    r, _ = b.submit("nlp", 1, 15, sim_actual_minutes=30)
    b.advance_to(10 * MIN)
    b.cancel(r.id)
    assert r.status == JobStatus.CANCELLED and b.nodes[r.node_id].used_gpus == 0
    b.drain()
    assert r.ended_at == pytest.approx(10 * MIN)   # the old job_end event was dropped


def test_trace_outcome_is_applied_at_actual_time():
    """A trace row marked failed ends as failed after its actual minutes."""
    b = make()
    j, _ = b.submit("nlp", 1, 90, sim_actual_minutes=3, sim_outcome=JobStatus.FAILED)
    b.drain()
    assert j.status == JobStatus.FAILED and j.ended_at - j.started_at == pytest.approx(3 * MIN)


def test_outage_backs_off_instead_of_retry_storm():
    """During an outage the broker waits and retries with backoff, then succeeds."""
    p = calm_provider(outage_start_prob=1.0, outage_min_s=20 * MIN, outage_max_s=20 * MIN)
    b = Broker(p)
    job, _ = b.submit("speech", 8, 60, sim_actual_minutes=10)
    p.cfg.outage_start_prob = 0.0          # only the first call starts an outage
    b.advance_to(60 * MIN)
    assert job.status in (JobStatus.RUNNING, JobStatus.SUCCEEDED)
    # Backoff 1, 2, 4, 8, 16 min: a handful of calls, not one per second.
    assert p.launches <= 7


def test_never_ready_node_does_not_strand_the_job():
    """If a node never boots, the job is placed on a new node after the failure report."""
    p = calm_provider(never_ready_prob=1.0)
    b = Broker(p)
    job, _ = b.submit("vision", 1, 30, sim_actual_minutes=30)
    p.cfg.never_ready_prob = 0.0
    b.advance_to(30 * MIN)
    first = next(iter(b.nodes.values()))
    assert first.status == NodeStatus.FAILED and first.ended_at == pytest.approx(15 * MIN)
    assert job.status == JobStatus.RUNNING and job.node_id != first.id


def test_node_limit_frees_an_idle_node_for_a_waiting_team():
    """At 10 nodes, an idle node of another team is terminated early to make room."""
    b = make(idle_timeout_s=60 * MIN)
    jobs = [b.submit(f"team{i}", 1, 15, sim_actual_minutes=15)[0] for i in range(10)]
    b.advance_to(30 * MIN)                 # all ran and ended; 10 idle nodes remain
    assert len(b.provider.alive) == 10
    late, _ = b.submit("late", 1, 15, sim_actual_minutes=15)
    assert sum(n.status == NodeStatus.TERMINATED for n in b.nodes.values()) == 1
    b.advance_to(40 * MIN)
    assert late.status == JobStatus.RUNNING


def test_fair_share_lets_a_small_team_through_a_burst():
    """A burst from one team does not make another team wait behind all of it."""
    def run(policy):
        b = make(policy=policy)
        burst = [b.submit("vision", 8, 60, sim_actual_minutes=60)[0] for _ in range(30)]
        b.advance_to(1)
        other, _ = b.submit("nlp", 8, 60, sim_actual_minutes=60)
        b.drain()
        return other.wait_seconds, burst
    fair_wait, _ = run("fair")
    fifo_wait, _ = run("fifo")
    assert fair_wait < fifo_wait


def test_same_seed_same_result():
    """Two identical runs give identical start times."""
    def run():
        b = Broker(FakeProvider(seed=5))
        js = [b.submit(t, g, 30, sim_actual_minutes=40)[0]
              for t, g in [("a", 1), ("b", 4), ("a", 2), ("c", 8)] * 5]
        b.drain()
        return [j.started_at for j in js]
    assert run() == run()
