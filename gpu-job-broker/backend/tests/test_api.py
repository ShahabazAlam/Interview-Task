"""Part 4 tests: the HTTP API."""
import pytest
from fastapi.testclient import TestClient

from broker.api import create_app
from broker.provider import FakeProvider, ProviderConfig


def calm():
    """Provider without random outages or never-ready nodes, so tests are exact."""
    return FakeProvider(seed=1, config=ProviderConfig(outage_start_prob=0, never_ready_prob=0))


@pytest.fixture
def db(tmp_path):
    return str(tmp_path / "api.db")


@pytest.fixture
def client(db):
    return TestClient(create_app(db, calm()))


def submit(c, **kw):
    body = {"team": "vision", "gpus": 2, "estimated_minutes": 30, **kw}
    return c.post("/jobs", json=body)


def test_submit_get_and_lifecycle(client):
    """Submit -> queued, advance -> running, advance -> succeeded."""
    r = submit(client, actual_minutes=20)
    assert r.status_code == 201 and r.json()["status"] == "queued"
    jid = r.json()["id"]
    client.post("/clock/advance", json={"minutes": 10})
    assert client.get(f"/jobs/{jid}").json()["status"] == "running"
    client.post("/clock/advance", json={"minutes": 30})
    assert client.get(f"/jobs/{jid}").json()["status"] == "succeeded"


def test_idempotency_header_returns_same_job(client):
    """Same Idempotency-Key: 201 then 200 with the same id, one job in total."""
    h = {"Idempotency-Key": "client-123"}
    a = client.post("/jobs", json={"team": "nlp", "gpus": 1, "estimated_minutes": 15}, headers=h)
    b = client.post("/jobs", json={"team": "nlp", "gpus": 1, "estimated_minutes": 15}, headers=h)
    assert (a.status_code, b.status_code) == (201, 200)
    assert a.json()["id"] == b.json()["id"] and len(client.get("/jobs").json()) == 1


@pytest.mark.parametrize("bad", [{"gpus": 3}, {"gpus": 16}, {"estimated_minutes": 0},
                                 {"priority": "urgent"}, {"team": ""}])
def test_invalid_input_is_422(client, bad):
    assert submit(client, **bad).status_code == 422


def test_cancel_and_complete(client):
    """Cancel a queued job; complete a running one; completing twice is 409."""
    q = submit(client).json()["id"]
    assert client.post(f"/jobs/{q}/cancel").json()["status"] == "cancelled"
    r = submit(client).json()["id"]
    client.post("/clock/advance", json={"minutes": 10})
    assert client.post(f"/jobs/{r}/complete", json={"succeeded": False}).json()["status"] == "failed"
    assert client.post(f"/jobs/{r}/complete", json={}).status_code == 409
    assert client.get("/jobs/j-999999").status_code == 404


def test_queue_nodes_cost_summary(client):
    """The read endpoints the dashboard uses all answer and agree."""
    submit(client, actual_minutes=60)
    assert len(client.get("/queue").json()) == 1
    client.post("/clock/advance", json={"minutes": 120})
    nodes = client.get("/nodes?all=true").json()
    assert len(nodes) == 1 and nodes[0]["team"] == "vision"
    cost = client.get("/cost").json()
    assert cost["teams"][0]["team"] == "vision" and cost["total"]["total_cost"] > 0
    s = client.get("/summary").json()
    assert s["jobs"]["succeeded"] == 1 and s["cost_total"] == pytest.approx(cost["total"]["total_cost"], abs=0.01)
    w = client.get("/cost", params={"from": "2025-03-03T00:00:00Z", "to": "2025-03-03T00:30:00Z"})
    assert w.status_code == 200
    assert client.get("/cost", params={"from": "yesterday"}).status_code == 422


def test_server_restart_keeps_everything(db):
    """A new app on the same database sees the same jobs, nodes and clock."""
    c1 = TestClient(create_app(db, calm()))
    jid = submit(c1, actual_minutes=600).json()["id"]
    c1.post("/clock/advance", json={"minutes": 30})
    before = (c1.get("/clock").json(), c1.get(f"/jobs/{jid}").json(), c1.get("/nodes").json())

    c2 = TestClient(create_app(db, calm()))             # "restart" the server
    after = (c2.get("/clock").json(), c2.get(f"/jobs/{jid}").json(), c2.get("/nodes").json())
    assert before == after and after[1]["status"] == "running"
