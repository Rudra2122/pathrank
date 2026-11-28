"""Read-only access to run telemetry: commit manifests (exact per-batch counts + lag histograms),
the progress JSONL (listener), reconciliation reports. Everything the console and the investigator
show comes from here, so numbers are reproducible from files."""
from __future__ import annotations

import json
import time
from collections import Counter
from pathlib import Path

from ..streaming.sink import percentiles

MAX_RANGE_S = 7 * 86400
MAX_ROWS = 50_000


class RunStore:
    def __init__(self, results_dir: str | Path, lake_root: str | Path | None = None):
        self.results = Path(results_dir)
        self.lake = Path(lake_root) if lake_root else None

    def runs(self) -> list[dict]:
        out = []
        for p in sorted(self.results.glob("stream.*.json")):
            if p.name.endswith(".ready"):
                continue
            s = json.loads(p.read_text())
            out.append({"run_id": s.get("run_id"), "status": s.get("status"), "events": s.get("events"),
                        "batches": s.get("batches"), "lag_ms": s.get("lag_ms"), "mode": s.get("mode"),
                        "trigger": s.get("trigger"), "updated_at": p.stat().st_mtime})
        return out

    def summary(self, run_id: str) -> dict:
        p = self.results / f"stream.{run_id}.json"
        if not p.exists():
            raise KeyError(run_id)
        s = json.loads(p.read_text())
        s["freshness"] = freshness(p.stat().st_mtime)
        return s

    def manifests(self, run_id: str) -> list[dict]:
        if self.lake is None:
            return []
        d = self.lake / "_commits" / f"run_id={run_id}"
        return [json.loads(f.read_text()) for f in sorted(d.glob("*.json"))] if d.exists() else []

    def progress(self, run_id: str, query: str | None = None) -> list[dict]:
        p = self.results / f"progress.{run_id}.jsonl"
        if not p.exists():
            return []
        rows = [json.loads(x) for x in p.read_text().splitlines() if x.strip()]
        return [r for r in rows if query is None or r["query"] == query][:MAX_ROWS]

    def latency(self, run_id: str, start_ms: int | None = None, end_ms: int | None = None) -> dict:
        """Exact percentiles over the batches committed in [start, end] (merged histograms)."""
        h: Counter = Counter()
        n = 0
        for m in self.manifests(run_id):
            if (start_ms and m["commit_ms"] < start_ms) or (end_ms and m["commit_ms"] > end_ms):
                continue
            h.update({int(k): v for k, v in m.get("lag_hist_ms", {}).items()})
            n += 1
        return {"batches": n, **percentiles(h, (0.5, 0.9, 0.95, 0.99))}

    def batch_series(self, run_id: str) -> list[dict]:
        out = []
        for m in self.manifests(run_id):
            h = Counter({int(k): v for k, v in m.get("lag_hist_ms", {}).items()})
            p = percentiles(h)
            st = m.get("stage_ms", {})
            row = {"batch_id": m["batch_id"], "commit_ms": m["commit_ms"], **m["counts"],
                   "write_s": (m["durable_ms"] - m["started_ms"]) / 1000, "p95_ms": p.get("p95")}
            for k in ("host_busy_pct", "pipeline_cpu_pct", "external_cpu_pct"):
                if k in m.get("cpu", {}):
                    row[k] = m["cpu"][k]
            if st:      # v2 manifests: split I/O from compute
                row["storage_s"] = sum(st.get(k, 0) for k in ("write_bronze", "write_quarantine", "partials")) / 1000
                row["compute_s"] = sum(st.get(k, 0) for k in ("validate_stats", "dedup")) / 1000
            out.append(row)
        return out

    def data_quality(self, run_id: str) -> dict:
        tot, reasons = Counter(), Counter()
        for m in self.manifests(run_id):
            tot.update(m["counts"])
            reasons.update(m.get("reject_reasons", {}))
        rec = self.results / f"reconciliation.{run_id}.json"
        r = json.loads(rec.read_text()) if rec.exists() else None
        return {"counts": dict(tot), "reject_reasons": dict(reasons),
                "reconciliation": None if r is None else {k: r.get(k) for k in (
                    "pass", "missing_event_ids", "unexpected_event_ids", "duplicate_event_ids",
                    "payload_mismatches", "quarantined", "deduplicated")},
                "late_dropped_by_watermark": sum(x.get("dropped_by_watermark", 0) for x in self.progress(run_id))}


def freshness(mtime: float, stale_after_s: float = 300) -> dict:
    age = time.time() - mtime
    return {"last_updated": mtime, "age_s": round(age, 1), "stale": age > stale_after_s}


def bounded_range(start: float, end: float) -> tuple[float, float]:
    if end < start:
        raise ValueError("end before start")
    if end - start > MAX_RANGE_S:
        raise ValueError(f"time range longer than {MAX_RANGE_S // 86400} days")
    return start, end
