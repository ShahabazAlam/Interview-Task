"""HTTP API for the Job Broker (FastAPI).

Run it:
    cd backend && uvicorn broker.api:app --reload
    Interactive docs: http://127.0.0.1:8000/docs

Endpoints (all JSON; times are ISO-8601 UTC strings of *simulated* time):

    POST /jobs                     submit a job (Idempotency-Key header or body field)
    GET  /jobs                     list jobs, optional ?status=&team=
    GET  /jobs/{id}                one job
    POST /jobs/{id}/cancel         cancel a queued or running job
    POST /jobs/{id}/complete       report that a running job ended
    GET  /queue                    queued jobs, oldest first
    GET  /nodes                    nodes; alive only unless ?all=true
    GET  /cost?from=&to=           GPU-hours and cost per team (ISO times)
    GET  /clock                    current simulated time
    POST /clock/advance            move simulated time forward
    GET  /summary                  headline numbers for the dashboard

Design notes
    * The API is a thin layer: every route calls one ``Broker`` method,
      so the replay and the API exercise exactly the same logic.
    * Time only moves through ``POST /clock/advance`` (simulated clock).
    * One lock serialises all requests. FastAPI runs plain ``def`` routes
      in a thread pool, and the broker is not thread-safe. One broker
      handles a few requests per second at most, so this costs nothing.
    * State is saved to SQLite after every request that changes it, so
      stopping the server never loses jobs, nodes or cost history.
"""
from __future__ import annotations

import os
import threading
from contextlib import contextmanager
from datetime import datetime, timedelta
from typing import Literal

from fastapi import FastAPI, Header, HTTPException, Query, Response
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field

from .costs import billed_interval, cost_report
from .models import Job, JobStatus, Node
from .provider import FakeProvider
from .scheduler import Broker, BrokerConfig
from .store import Store


# --------------------------------------------------------------------------
# Request bodies
# --------------------------------------------------------------------------


class SubmitIn(BaseModel):
    """Body of ``POST /jobs``."""

    team: str = Field(min_length=1, max_length=64, examples=["vision"])
    gpus: Literal[1, 2, 4, 8]
    estimated_minutes: int = Field(gt=0, le=7 * 24 * 60)
    priority: Literal["low", "normal", "high"] = "normal"
    idempotency_key: str | None = Field(default=None, max_length=200,
                                        description="Used if no Idempotency-Key header is sent")
    actual_minutes: float | None = Field(
        default=None, gt=0,
        description="Simulation only: the job ends by itself after this many simulated minutes. "
                    "Leave empty to end it with /complete or /cancel.")
    outcome: Literal["succeeded", "failed", "cancelled"] = Field(
        default="succeeded", description="Simulation only: final state when actual_minutes is up.")


class CompleteIn(BaseModel):
    """Body of ``POST /jobs/{id}/complete``."""

    succeeded: bool = True


class AdvanceIn(BaseModel):
    """Body of ``POST /clock/advance``."""

    minutes: float = Field(gt=0, le=14 * 24 * 60)


# --------------------------------------------------------------------------
# App
# --------------------------------------------------------------------------


def create_app(db_path: str = "broker.db", provider: FakeProvider | None = None,
               config: BrokerConfig | None = None) -> FastAPI:
    """Build the app around one broker backed by ``db_path``.

    On start the last snapshot is loaded; if there is none, a fresh
    broker is created with ``provider`` and ``config`` (defaults: the
    exercise's provider behaviour with seed 42, and the default config).
    Tests pass a temporary path and a provider without random failures.
    """
    store = Store(db_path)
    broker = store.load() or Broker(provider or FakeProvider(seed=42),
                                    config=config or BrokerConfig())
    lock = threading.Lock()

    app = FastAPI(title="GPU Job Broker", version="1.0",
                  description="Places jobs on rented GPU nodes and reports cost per team.")
    app.state.broker = broker
    app.state.store = store
    # The Angular dev server runs on another port.
    app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"],
                       allow_headers=["*"])

    epoch = datetime.fromisoformat(broker.cfg.sim_epoch)

    def iso(t: float | None) -> str | None:
        return None if t is None else (epoch + timedelta(seconds=t)).isoformat()

    def to_sim(s: str) -> float:
        try:
            dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
        except ValueError:
            raise HTTPException(422, f"not an ISO time: {s}")
        if dt.tzinfo is None:
            raise HTTPException(422, "time must include a timezone, e.g. Z")
        return (dt - epoch).total_seconds()

    @contextmanager
    def changing():
        """Hold the lock for a state-changing call, then save."""
        with lock:
            yield app.state.broker
            store.save(app.state.broker)

    def job_view(j: Job) -> dict:
        b = app.state.broker
        waited = (j.started_at if j.started_at is not None else
                  (j.ended_at if j.ended_at is not None else b.clock.now)) - j.submitted_at
        return {"id": j.id, "team": j.team, "gpus": j.gpus,
                "estimated_minutes": j.estimated_minutes, "priority": j.priority.value,
                "status": j.status.value, "idempotency_key": j.idempotency_key,
                "node_id": j.node_id, "submitted_at": iso(j.submitted_at),
                "started_at": iso(j.started_at), "ended_at": iso(j.ended_at),
                "wait_minutes": round(waited / 60, 1)}

    def node_view(n: Node) -> dict:
        b = app.state.broker
        s, e = billed_interval(n, b.clock.now)
        return {"id": n.id, "type": n.type_name, "team": n.team, "status": n.status.value,
                "total_gpus": n.total_gpus, "used_gpus": n.used_gpus, "free_gpus": n.free_gpus,
                "job_ids": sorted(n.job_ids), "price_per_hour": n.type.price_per_hour,
                "launched_at": iso(n.launched_at), "ready_at": iso(n.ready_at),
                "ended_at": iso(n.ended_at),
                "idle_minutes": (round((b.clock.now - n.idle_since) / 60, 1)
                                 if n.idle_since is not None and n.alive else None),
                "cost_so_far": round((e - s) / 3600 * n.type.price_per_hour, 2)}

    def get_job(b: Broker, job_id: str) -> Job:
        if job_id not in b.jobs:
            raise HTTPException(404, f"no job {job_id}")
        return b.jobs[job_id]

    # ------------------------------------------------------------------ jobs

    @app.post("/jobs", status_code=201, tags=["jobs"])
    def submit(body: SubmitIn, response: Response,
               idempotency_key: str | None = Header(default=None)):
        """Submit a job. Re-sending the same key returns the same job with 200."""
        key = idempotency_key or body.idempotency_key
        with changing() as b:
            job, created = b.submit(body.team, body.gpus, body.estimated_minutes, body.priority,
                                    idempotency_key=key, sim_actual_minutes=body.actual_minutes,
                                    sim_outcome=JobStatus(body.outcome))
        if not created:
            response.status_code = 200
        return job_view(job)

    @app.get("/jobs", tags=["jobs"])
    def list_jobs(status: JobStatus | None = None, team: str | None = None,
                  limit: int = Query(default=500, le=5000)):
        """Jobs, newest first, optionally filtered."""
        with lock:
            jobs = [j for j in reversed(list(app.state.broker.jobs.values()))
                    if (status is None or j.status == status) and (team is None or j.team == team)]
            return [job_view(j) for j in jobs[:limit]]

    @app.get("/jobs/{job_id}", tags=["jobs"])
    def read_job(job_id: str):
        with lock:
            return job_view(get_job(app.state.broker, job_id))

    @app.post("/jobs/{job_id}/cancel", tags=["jobs"])
    def cancel(job_id: str):
        """Cancel a queued or running job. Cancelling a finished job changes nothing."""
        with changing() as b:
            return job_view(b.cancel(get_job(b, job_id).id))

    @app.post("/jobs/{job_id}/complete", tags=["jobs"])
    def complete(job_id: str, body: CompleteIn):
        """Report that a running job finished (succeeded or failed)."""
        with changing() as b:
            job = get_job(b, job_id)
            if job.status != JobStatus.RUNNING:
                raise HTTPException(409, f"job {job_id} is {job.status.value}, not running")
            return job_view(b.complete(job_id, body.succeeded))

    # ----------------------------------------------------------- queue/nodes

    @app.get("/queue", tags=["fleet"])
    def queue():
        """Queued jobs, oldest first."""
        with lock:
            b = app.state.broker
            return [job_view(b.jobs[jid]) for jid in b.queue]

    @app.get("/nodes", tags=["fleet"])
    def nodes(all: bool = False):
        """Alive nodes (booting or ready); ``?all=true`` includes ended ones."""
        with lock:
            return [node_view(n) for n in app.state.broker.nodes.values() if all or n.alive]

    # ------------------------------------------------------------------ cost

    @app.get("/cost", tags=["cost"])
    def cost(from_: str | None = Query(default=None, alias="from"),
             to: str | None = Query(default=None)):
        """GPU-hours and cost per team. Default window: everything up to now."""
        with lock:
            b = app.state.broker
            start = to_sim(from_) if from_ else float("-inf")
            end = to_sim(to) if to else b.clock.now
            if end < start:
                raise HTTPException(422, "'to' is before 'from'")
            rep = cost_report(b, start, end)
        rnd = lambda d: {k: round(v, 3) if isinstance(v, float) else v for k, v in d.items()}
        return {"from": iso(start) if from_ else None, "to": iso(end),
                "teams": [rnd(r) for r in rep["teams"]], "total": rnd(rep["total"])}

    # ----------------------------------------------------------------- clock

    @app.get("/clock", tags=["clock"])
    def clock():
        with lock:
            return {"now": iso(app.state.broker.clock.now)}

    @app.post("/clock/advance", tags=["clock"])
    def advance(body: AdvanceIn):
        """Move simulated time forward; jobs end, nodes boot and idle nodes are reaped."""
        with changing() as b:
            b.advance_to(b.clock.now + body.minutes * 60)
            return {"now": iso(b.clock.now)}

    # --------------------------------------------------------------- summary

    @app.get("/summary", tags=["fleet"])
    def summary():
        """Headline numbers for the dashboard."""
        with lock:
            b = app.state.broker
            alive = [n for n in b.nodes.values() if n.alive]
            counts = {s.value: 0 for s in JobStatus}
            for j in b.jobs.values():
                counts[j.status.value] += 1
            rep = cost_report(b, float("-inf"), b.clock.now)["total"]
            return {"now": iso(b.clock.now), "jobs": counts, "nodes_alive": len(alive),
                    "gpus_total": sum(n.total_gpus for n in alive),
                    "gpus_used": sum(n.used_gpus for n in alive),
                    "cost_total": round(rep["total_cost"], 2),
                    "cost_idle": round(rep["idle_cost"], 2),
                    "idle_share": round(rep["idle_share"], 3),
                    "policy": b.cfg.policy}

    return app


_app: FastAPI | None = None


def __getattr__(name: str):
    """Create ``app`` on first use, for ``uvicorn broker.api:app``.

    Lazy so that importing this module (for example in tests) does not
    open a database file. Choose the file with the BROKER_DB variable.
    """
    global _app
    if name == "app":
        if _app is None:
            _app = create_app(os.environ.get("BROKER_DB", "broker.db"))
        return _app
    raise AttributeError(name)
