"""Replay the week of trace through the simulator and report the results.

Usage (from ``backend/``):
    python scripts/replay.py                      # fair vs fifo, prints a report
    python scripts/replay.py --out ../docs/replay_results.md
    python scripts/replay.py --policy fair --db broker.db   # save for the UI

Cleaning decisions (the trace is deliberately imperfect):
    * Mixed time zones: some rows use +01:00 or -07:00. All are converted
      to UTC before anything else.
    * Rows out of order: sorted by UTC submit time (stable, so equal
      times keep file order).
    * Exact duplicate rows (identical after UTC conversion, all columns
      including actual_minutes and outcome): treated as a client retry of
      the same request. The trace has no client key, so the replay plays
      the client and derives the key from the whole row; the broker then
      returns the first job instead of creating a second one. Rows that
      differ in actual_minutes are different jobs, even if submitted in
      the same second (the vision burst has many such rows).
    * gpus = 3: not an allowed size. Rounded up to 4, the smallest allowed
      size that satisfies the request.
    * gpus = 16: larger than any node and a job runs on one node, so it
      can never be placed. Rejected and reported, as the API would
      (422); in reality the team would split the job.
    * Rows that cannot be parsed are skipped and counted.
    * Failed and cancelled rows run for their actual_minutes and then end
      with that outcome; they count for cost and wait time.

Simulated time 0 is midnight UTC of the first trace day.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import math
import sys
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))   # import broker from backend/

from broker.costs import cost_report                              # noqa: E402
from broker.models import ALLOWED_GPUS, JobStatus, NodeStatus     # noqa: E402
from broker.provider import FakeProvider                          # noqa: E402
from broker.scheduler import Broker, BrokerConfig                 # noqa: E402
from broker.store import Store                                    # noqa: E402

DEFAULT_TRACE = Path(__file__).resolve().parents[2] / "data" / "01a_trace.csv"


@dataclass
class Row:
    """One cleaned trace row, ready to submit."""

    t: datetime
    team: str
    gpus: int
    estimated_minutes: int
    actual_minutes: float
    priority: str
    outcome: JobStatus
    key: str


@dataclass
class Cleaning:
    """Counts of every fix applied to the trace, for the report."""

    rows_read: int = 0
    tz_converted: int = 0
    out_of_order: int = 0
    gpus_rounded_up: int = 0
    rejected_too_big: list[str] = field(default_factory=list)
    unparseable: list[str] = field(default_factory=list)
    duplicates: int = 0          # filled in after the replay


def load_trace(path: Path) -> tuple[list[Row], Cleaning]:
    """Read and clean the trace CSV.

    Returns:
        The rows to submit, sorted by UTC time, and the cleaning counts.
    """
    rows: list[Row] = []
    c = Cleaning()
    prev: datetime | None = None
    with open(path, newline="") as f:
        for line_no, r in enumerate(csv.DictReader(f), start=2):
            c.rows_read += 1
            try:
                raw_t = r["submitted_at"].strip()
                t = datetime.fromisoformat(raw_t.replace("Z", "+00:00"))
                if t.tzinfo is None:
                    raise ValueError("no time zone")
                if not raw_t.endswith("Z"):
                    c.tz_converted += 1
                t = t.astimezone(timezone.utc)
                gpus = int(r["gpus"])
                est = int(r["estimated_minutes"])
                act = float(r["actual_minutes"])
                prio = r["priority"].strip()
                outcome = JobStatus(r["outcome"].strip())
                team = r["team"].strip()
                if prio not in ("low", "normal", "high") or not team or est <= 0 or act < 0:
                    raise ValueError("bad field value")
            except (KeyError, ValueError) as e:
                c.unparseable.append(f"line {line_no}: {e}")
                continue

            if prev is not None and t < prev:
                c.out_of_order += 1
            prev = t

            # The key is built from the original request, before any fix,
            # so two copies of the same row always get the same key.
            key = hashlib.sha1("|".join([t.isoformat(), team, str(gpus), str(est), str(act),
                                         prio, outcome.value]).encode()).hexdigest()[:16]
            if gpus not in ALLOWED_GPUS:
                bigger = [g for g in ALLOWED_GPUS if g >= gpus]
                if not bigger:
                    c.rejected_too_big.append(f"line {line_no}: {team} asked for {gpus} GPUs")
                    continue
                gpus = bigger[0]
                c.gpus_rounded_up += 1
            rows.append(Row(t, team, gpus, est, act, prio, outcome, key))

    rows.sort(key=lambda r: r.t)   # stable: equal times keep file order
    return rows, c


def replay(rows: list[Row], policy: str, seed: int, idle_minutes: float) -> tuple[Broker, int]:
    """Run the cleaned rows through a fresh broker until everything has ended.

    Returns:
        The finished broker and how many rows were idempotent repeats.
    """
    t0 = rows[0].t.replace(hour=0, minute=0, second=0, microsecond=0)
    cfg = BrokerConfig(policy=policy, idle_timeout_s=idle_minutes * 60, sim_epoch=t0.isoformat())
    b = Broker(FakeProvider(seed=seed), config=cfg)
    repeats = 0
    for r in rows:
        b.advance_to((r.t - t0).total_seconds())
        _, created = b.submit(r.team, r.gpus, r.estimated_minutes, r.priority,
                              idempotency_key=r.key, sim_actual_minutes=r.actual_minutes,
                              sim_outcome=r.outcome)
        repeats += not created
    b.drain()
    return b, repeats


def pct(sorted_vals: list[float], q: float) -> float:
    """Nearest-rank percentile (q in 0..100) of an already sorted list."""
    if not sorted_vals:
        return float("nan")
    return sorted_vals[max(0, math.ceil(q / 100 * len(sorted_vals)) - 1)]


def summarize(b: Broker) -> dict:
    """Wait-time percentiles and cost per team, plus totals."""
    cost = {r["team"]: r for r in cost_report(b, float("-inf"), float("inf"))["teams"]}
    teams: dict[str, list[float]] = {}
    for j in b.jobs.values():
        teams.setdefault(j.team, []).append(j.wait_seconds / 60)
    out = {}
    for team in sorted(teams):
        w = sorted(teams[team])
        c = cost.get(team, {})
        out[team] = {"jobs": len(w), "p50": pct(w, 50), "p95": pct(w, 95), "max": w[-1],
                     "within_10": sum(x <= 10 for x in w) / len(w),
                     "gpu_hours": c.get("gpu_hours", 0.0), "cost": c.get("total_cost", 0.0),
                     "idle": c.get("idle_cost", 0.0)}
    allw = sorted(j.wait_seconds / 60 for j in b.jobs.values())
    total_cost = sum(v["cost"] for v in out.values())
    idle = sum(v["idle"] for v in out.values())
    out["ALL"] = {"jobs": len(allw), "p50": pct(allw, 50), "p95": pct(allw, 95), "max": allw[-1],
                  "within_10": sum(x <= 10 for x in allw) / len(allw),
                  "gpu_hours": sum(v["gpu_hours"] for v in out.values()),
                  "cost": total_cost, "idle": idle,
                  "nodes": len(b.nodes),
                  "never_ready": sum(n.status == NodeStatus.FAILED for n in b.nodes.values()),
                  "capacity_failures": b.provider.capacity_failures}
    return out


def table(s: dict) -> str:
    """Markdown table of one summary."""
    lines = ["| team | jobs | wait p50 (min) | wait p95 (min) | max (min) | started <= 10 min "
             "| GPU-hours | cost ($) | of which idle ($) |",
             "|---|---:|---:|---:|---:|---:|---:|---:|---:|"]
    for team, v in s.items():
        name = f"**{team}**" if team == "ALL" else team
        lines.append(f"| {name} | {v['jobs']} | {v['p50']:.1f} | {v['p95']:.1f} | {v['max']:.0f} "
                     f"| {v['within_10']:.0%} | {v['gpu_hours']:.1f} | {v['cost']:.2f} "
                     f"| {v['idle']:.2f} |")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("trace", nargs="?", type=Path, default=DEFAULT_TRACE)
    ap.add_argument("--policy", choices=["fair", "fifo", "both"], default="both")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--idle-minutes", type=float, default=10)
    ap.add_argument("--db", help="save the final state of the (first) policy here, for the UI")
    ap.add_argument("--out", type=Path, help="also write the report to this markdown file")
    args = ap.parse_args(argv)

    rows, cleaning = load_trace(args.trace)
    policies = ["fair", "fifo"] if args.policy == "both" else [args.policy]

    parts = [f"# Trace replay results\n\nTrace: `{args.trace.name}`, seed {args.seed}, "
             f"idle timeout {args.idle_minutes:g} min. Generated by `scripts/replay.py`.\n"]
    summaries = {}
    for i, pol in enumerate(policies):
        b, repeats = replay(rows, pol, args.seed, args.idle_minutes)
        cleaning.duplicates = repeats
        summaries[pol] = s = summarize(b)
        a = s["ALL"]
        parts.append(f"## Policy: {pol}\n\n{table(s)}\n\n"
                     f"Total cost **${a['cost']:.2f}**, idle share {a['idle'] / a['cost']:.0%}, "
                     f"{a['nodes']} nodes launched, {a['never_ready']} never became ready, "
                     f"{a['capacity_failures']} launch calls refused for capacity.\n")
        if args.db and i == 0:
            Store(args.db).save(b)

    if args.policy == "both":
        sweep = ["## Idle timeout sensitivity (fair policy)\n",
                 "| idle timeout (min) | total cost ($) | idle share | wait p95 (min) | "
                 "started <= 10 min |", "|---:|---:|---:|---:|---:|"]
        for m in (0, 5, 10, 20, 30):
            a = summarize(replay(rows, "fair", args.seed, m)[0])["ALL"]
            sweep.append(f"| {m} | {a['cost']:.2f} | {a['idle'] / a['cost']:.0%} "
                         f"| {a['p95']:.1f} | {a['within_10']:.0%} |")
        parts.append("\n".join(sweep) + "\n")

    c = cleaning
    parts.append("## Data cleaning\n\n"
                 f"- Rows read: {c.rows_read}\n"
                 f"- Time zones converted to UTC: {c.tz_converted}\n"
                 f"- Rows out of order (sorted): {c.out_of_order}\n"
                 f"- Exact duplicates, treated as retries (idempotent): {c.duplicates}\n"
                 f"- gpus=3 rounded up to 4: {c.gpus_rounded_up}\n"
                 f"- Rejected, larger than any node: {len(c.rejected_too_big)} "
                 f"({'; '.join(c.rejected_too_big) or 'none'})\n"
                 f"- Unparseable rows skipped: {len(c.unparseable)}\n")
    report = "\n".join(parts)
    print(report)
    if args.out:
        args.out.write_text(report)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
