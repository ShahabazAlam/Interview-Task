"""Part 4 tests: trace cleaning and the full replay."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

from replay import DEFAULT_TRACE, load_trace, main, replay, summarize  # noqa: E402

CSV_HEAD = "submitted_at,team,gpus,estimated_minutes,actual_minutes,priority,outcome\n"


def write(tmp_path, body):
    p = tmp_path / "t.csv"
    p.write_text(CSV_HEAD + body)
    return p


def test_cleaning_rules(tmp_path):
    """Time zones, order, gpus=3, gpus=16, duplicates and junk are all handled."""
    p = write(tmp_path,
              "2025-03-03T02:00:00Z,nlp,2,15,10,high,succeeded\n"
              "2025-03-03T02:30:00+01:00,nlp,2,15,10,high,succeeded\n"   # = 01:30Z, earlier
              "2025-03-03T02:00:00Z,nlp,2,15,10,high,succeeded\n"        # exact duplicate
              "2025-03-03T02:00:00Z,nlp,2,15,11,high,succeeded\n"        # differs: new job
              "2025-03-03T03:00:00Z,nlp,3,60,55,normal,succeeded\n"
              "2025-03-03T04:00:00Z,nlp,16,60,55,normal,succeeded\n"
              "not-a-time,nlp,1,15,10,low,succeeded\n")
    rows, c = load_trace(p)
    assert c.tz_converted == 1 and c.out_of_order == 1
    assert c.gpus_rounded_up == 1 and [r.gpus for r in rows if r.estimated_minutes == 60] == [4]
    assert len(c.rejected_too_big) == 1 and len(c.unparseable) == 1
    assert rows[0].t.hour == 1                     # sorted after UTC conversion
    _, repeats = replay(rows, "fair", seed=1, idle_minutes=10)
    assert repeats == 1                            # only the exact copy


def test_full_trace_replays_quickly_and_completely():
    """The real trace: every job ends, the 14 exact duplicates are caught."""
    rows, c = load_trace(DEFAULT_TRACE)
    b, repeats = replay(rows, "fair", seed=42, idle_minutes=10)
    assert repeats == 14 and not b.queue
    assert all(j.status.is_final for j in b.jobs.values())
    assert all(not n.alive for n in b.nodes.values())          # nothing left billing
    s = summarize(b)
    assert s["ALL"]["jobs"] == 479 and s["ALL"]["cost"] > 0


def test_cli_writes_report(tmp_path):
    out = tmp_path / "r.md"
    assert main(["--policy", "fair", "--out", str(out), "--db", str(tmp_path / "r.db")]) == 0
    assert "Policy: fair" in out.read_text() and (tmp_path / "r.db").exists()
