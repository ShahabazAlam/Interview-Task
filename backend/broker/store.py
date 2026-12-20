"""SQLite persistence, so the broker survives a stop and restart.

What is saved
    Everything needed to carry on exactly where we stopped: all jobs, all
    nodes (including terminated ones, which are the cost history), the
    pending events of the simulated clock, the broker's counters and
    backoff state, the config, and the fake provider's state.

How it is saved
    ``save`` writes a full snapshot inside one SQLite transaction. Either
    the whole snapshot is written or none of it is, so a crash in the
    middle of a save leaves the previous snapshot intact. The API calls
    ``save`` after every request that changes state.

    A full snapshot is simple and obviously correct. At this scale (a
    week is about 500 jobs and 200 nodes) it takes a few milliseconds.
    With far more history the next step would be to save only changed
    rows, or to append an event log.

Why save pending events instead of recomputing them
    The events ("job j-12 ends at t", "check node n-4 for idleness at t")
    already describe the future. Saving them as rows and putting them
    back on load means the restarted broker makes exactly the same
    decisions as one that never stopped (a test checks this).
"""
from __future__ import annotations

import json
import sqlite3
from dataclasses import asdict
from pathlib import Path

from .clock import Event, SimClock
from .models import Job, JobStatus, Node, NodeStatus, Priority
from .provider import FakeProvider
from .scheduler import Broker, BrokerConfig

SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL                 -- JSON
);
CREATE TABLE IF NOT EXISTS jobs (
    id TEXT PRIMARY KEY,
    team TEXT NOT NULL,
    gpus INTEGER NOT NULL,
    estimated_minutes INTEGER NOT NULL,
    priority TEXT NOT NULL,
    submitted_at REAL NOT NULL,
    status TEXT NOT NULL,
    idempotency_key TEXT UNIQUE,
    node_id TEXT,
    started_at REAL,
    ended_at REAL,
    sim_actual_minutes REAL,
    sim_outcome TEXT
);
CREATE TABLE IF NOT EXISTS nodes (
    id TEXT PRIMARY KEY,
    type_name TEXT NOT NULL,
    team TEXT NOT NULL,
    launched_at REAL NOT NULL,
    status TEXT NOT NULL,
    ready_at REAL,
    ended_at REAL,
    used_gpus INTEGER NOT NULL,
    job_ids TEXT NOT NULL,              -- JSON list
    idle_since REAL
);
CREATE TABLE IF NOT EXISTS events (
    seq INTEGER PRIMARY KEY,
    time REAL NOT NULL,
    kind TEXT NOT NULL,
    payload TEXT NOT NULL               -- JSON
);
"""

_JOB_COLS = ("id", "team", "gpus", "estimated_minutes", "priority", "submitted_at", "status",
             "idempotency_key", "node_id", "started_at", "ended_at",
             "sim_actual_minutes", "sim_outcome")
_NODE_COLS = ("id", "type_name", "team", "launched_at", "status", "ready_at", "ended_at",
              "used_gpus", "job_ids", "idle_since")


class Store:
    """Saves and loads a ``Broker`` to and from one SQLite file."""

    def __init__(self, path: str | Path) -> None:
        """Open (or create) the database file.

        Args:
            path: File path, or ``":memory:"`` for tests.
        """
        self.path = str(path)
        self.conn = sqlite3.connect(self.path, check_same_thread=False)
        self.conn.executescript(SCHEMA)

    def close(self) -> None:
        self.conn.close()

    # ------------------------------------------------------------------
    def save(self, b: Broker) -> None:
        """Write a full snapshot of ``b`` atomically (one transaction)."""
        meta = {
            "clock_now": b.clock.now,
            "next_seq": b.clock.next_seq,
            "next_job_no": b.next_job_no,
            "backoff_s": b._backoff_s,
            "no_launch_until": b._no_launch_until,
            "config": asdict(b.cfg),
            "provider": b.provider.state(),
        }
        jobs = [(j.id, j.team, j.gpus, j.estimated_minutes, j.priority.value, j.submitted_at,
                 j.status.value, j.idempotency_key, j.node_id, j.started_at, j.ended_at,
                 j.sim_actual_minutes, j.sim_outcome.value if j.sim_outcome else None)
                for j in b.jobs.values()]
        nodes = [(n.id, n.type_name, n.team, n.launched_at, n.status.value, n.ready_at,
                  n.ended_at, n.used_gpus, json.dumps(sorted(n.job_ids)), n.idle_since)
                 for n in b.nodes.values()]
        events = [(e.seq, e.time, e.kind, json.dumps(e.payload)) for e in b.clock.pending()]

        with self.conn:   # commits on success, rolls back on any error
            for t in ("meta", "jobs", "nodes", "events"):
                self.conn.execute(f"DELETE FROM {t}")
            self.conn.executemany("INSERT INTO meta VALUES (?, ?)",
                                  [(k, json.dumps(v)) for k, v in meta.items()])
            self.conn.executemany(
                f"INSERT INTO jobs VALUES ({','.join('?' * len(_JOB_COLS))})", jobs)
            self.conn.executemany(
                f"INSERT INTO nodes VALUES ({','.join('?' * len(_NODE_COLS))})", nodes)
            self.conn.executemany("INSERT INTO events VALUES (?, ?, ?, ?)", events)

    # ------------------------------------------------------------------
    def load(self) -> Broker | None:
        """Rebuild the broker from the last snapshot.

        Returns:
            The broker, or None if the database is empty (first start).
        """
        meta = {k: json.loads(v) for k, v in self.conn.execute("SELECT key, value FROM meta")}
        if not meta:
            return None

        clock = SimClock(start=meta["clock_now"])
        clock.next_seq = meta["next_seq"]
        b = Broker(FakeProvider.from_state(meta["provider"]), clock,
                   BrokerConfig(**meta["config"]))
        b.next_job_no = meta["next_job_no"]
        b._backoff_s = meta["backoff_s"]
        b._no_launch_until = meta["no_launch_until"]

        for row in self.conn.execute(f"SELECT {','.join(_JOB_COLS)} FROM jobs"):
            r = dict(zip(_JOB_COLS, row))
            job = Job(**{**r, "priority": Priority(r["priority"]), "status": JobStatus(r["status"]),
                         "sim_outcome": JobStatus(r["sim_outcome"]) if r["sim_outcome"] else None})
            b.jobs[job.id] = job
            if job.idempotency_key:
                b._by_key[job.idempotency_key] = job.id

        # Queue order = submit order; job ids are zero-padded, so they sort by it.
        for jid in sorted(j.id for j in b.jobs.values() if j.status == JobStatus.QUEUED):
            b.queue[jid] = None

        for row in self.conn.execute(f"SELECT {','.join(_NODE_COLS)} FROM nodes"):
            r = dict(zip(_NODE_COLS, row))
            b.nodes[r["id"]] = Node(**{**r, "status": NodeStatus(r["status"]),
                                       "job_ids": set(json.loads(r["job_ids"]))})

        for seq, t, kind, payload in self.conn.execute(
                "SELECT seq, time, kind, payload FROM events ORDER BY seq"):
            b.attach_event(Event(t, seq, kind, json.loads(payload)))
        return b
