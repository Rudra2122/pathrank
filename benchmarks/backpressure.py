"""Overload characterization: a fluid-queue model, and the same quantities measured from a run's
progress log (results/streaming/progress.<run_id>.jsonl written by the telemetry listener).

Model (single queue, constant rates): backlog(t) = max(0, (lambda - mu) * t); drain after the
producer stops = backlog / mu; drain while load continues at lambda' < mu = backlog / (mu - lambda').
`maxOffsetsPerTrigger` caps rows per micro-batch (the consumer side); it does NOT slow the producer.
Producer-side admission control is the replay producer's --rate cap; Kafka retention + disk bound how
long overload can last before offsets are deleted (the stream then fails: failOnDataLoss=true).
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path


def fluid(incoming: float, capacity: float, duration_s: float, after_rate: float = 0.0) -> dict:
    growth = incoming - capacity
    backlog = max(0.0, growth * duration_s)
    drain = backlog / (capacity - after_rate) if backlog and capacity > after_rate else (0.0 if not backlog else None)
    return {"backlog_growth_per_s": growth, "backlog_at_end": backlog, "drain_s": drain,
            "overloaded": growth > 0, "utilization": incoming / capacity if capacity else None}


def retention_headroom(backlog_growth_per_s: float, bytes_per_event: float, retention_s: float,
                       disk_free_bytes: float) -> dict:
    """How long overload can last before Kafka retention or disk becomes the failure."""
    if backlog_growth_per_s <= 0:
        return {"limit": None, "seconds": None}
    disk_s = disk_free_bytes / (backlog_growth_per_s * bytes_per_event)
    return {"limit": "disk" if disk_s < retention_s else "retention", "seconds": min(disk_s, retention_s)}


def from_progress(path: Path, query: str = "bronze") -> dict:
    rows = [json.loads(line) for line in path.read_text().splitlines() if line.strip()]
    rows = [r for r in rows if r["query"] == query]
    if not rows:
        return {}
    lag = [sum(r["kafka_lag"].values()) for r in rows]
    peak = max(range(len(lag)), key=lag.__getitem__)
    inp = [r["input_rps"] for r in rows]
    proc = [r["processed_rps"] for r in rows]
    drained = next((i for i in range(peak, len(lag)) if lag[i] == 0), None)
    t = [r["timestamp"] for r in rows]
    from datetime import datetime
    ts = [datetime.fromisoformat(x.replace("Z", "+00:00")).timestamp() for x in t]
    return {"batches": len(rows), "peak_lag": lag[peak], "peak_at": t[peak],
            "mean_input_rps": sum(inp) / len(inp), "mean_processed_rps": sum(proc) / len(proc),
            "max_processed_rps": max(proc),
            "drain_s_from_peak": (ts[drained] - ts[peak]) if drained is not None else None,
            "recovered": drained is not None}


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--incoming", type=float, default=150_000)
    ap.add_argument("--capacity", type=float, default=127_900)   # README sweep: 1 s trigger, 150K/s offered
    ap.add_argument("--duration", type=float, default=120)
    ap.add_argument("--progress", help="progress JSONL from a real run")
    a = ap.parse_args()
    print(json.dumps(from_progress(Path(a.progress)) if a.progress else fluid(a.incoming, a.capacity, a.duration), indent=1))
