"""Read-only access to run telemetry: commit manifests (exact per-batch counts + lag histograms),
the progress JSONL (listener), reconciliation reports. Everything the console and the investigator
show comes from here, so numbers are reproducible from files."""
from __future__ import annotations

import json
import os
import time
from collections import Counter
from pathlib import Path
from urllib.parse import urlparse

from ..streaming.sink import percentiles

MAX_RANGE_S = 7 * 86400
MAX_ROWS = 50_000


class RunStore:
    def __init__(self, results_dir: str | Path, lake_root: str | Path | None = None):
        self.results = Path(results_dir)
        self.lake = Path(lake_root) if lake_root else None
        self._src: dict[str, str] = {}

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
        self.manifests(run_id)
        s["manifest_source"] = self._src.get(run_id, "none")
        return s

    def manifests(self, run_id: str) -> list[dict]:
        """Where the per-batch detail comes from, in order:
        1. a local lake (PATHRANK_LAKE): exact per-ms lag histograms;
        2. the run's own lake (`lake_root` in the run summary): a local dir, or MinIO/S3 if it's up;
        3. the run summary's per_batch copy: works after `make stream-down` wiped MinIO, but has lag
           percentiles per batch instead of the exact histogram.
        (v2.0 only did 1, so the console showed nothing for any Kafka run.)"""
        if self.lake is not None:
            d = self.lake / "_commits" / f"run_id={run_id}"
            if d.exists():
                self._src[run_id] = "local lake"
                return [json.loads(f.read_text()) for f in sorted(d.glob("*.json"))]
        p = self.results / f"stream.{run_id}.json"
        summ = json.loads(p.read_text()) if p.exists() else {}
        root = summ.get("lake_root") or ""
        if root.startswith("file://"):
            d = Path(urlparse(root).path) / "_commits" / f"run_id={run_id}"
            if d.exists():
                self._src[run_id] = "local lake"
                return [json.loads(f.read_text()) for f in sorted(d.glob("*.json"))]
        if root.startswith(("s3a://", "s3://")):
            ms = _s3_manifests(root, run_id)
            if ms:
                self._src[run_id] = "MinIO"
                return ms
        if summ.get("per_batch"):
            self._src[run_id] = "run summary"
            return [{"batch_id": b["batch_id"], "commit_ms": b["commit_ms"],
                     "started_ms": b.get("started_ms", b["commit_ms"] - int(b.get("write_s", 0) * 1000)),
                     "durable_ms": b.get("durable_ms", b["commit_ms"]),
                     "counts": {k: b[k] for k in ("input", "accepted", "quarantined", "deduplicated") if k in b},
                     "stage_ms": b.get("stage_ms", {}), "cpu": b.get("cpu", {}),
                     "reject_reasons": b.get("reject_reasons", {}), "lag_pct_ms": b.get("lag_pct_ms", {})}
                    for b in summ["per_batch"]]
        self._src[run_id] = "none"
        return []

    def progress(self, run_id: str, query: str | None = None) -> list[dict]:
        p = self.results / f"progress.{run_id}.jsonl"
        if not p.exists():
            return []
        rows = [json.loads(x) for x in p.read_text().splitlines() if x.strip()]
        return [r for r in rows if query is None or r["query"] == query][:MAX_ROWS]

    def latency(self, run_id: str, start_ms: int | None = None, end_ms: int | None = None) -> dict:
        """Exact percentiles over the batches committed in [start, end] (merged histograms)."""
        h: Counter = Counter()
        n, approx = 0, []
        for m in self.manifests(run_id):
            if (start_ms and m["commit_ms"] < start_ms) or (end_ms and m["commit_ms"] > end_ms):
                continue
            if "lag_hist_ms" in m:
                h.update({int(k): v for k, v in m["lag_hist_ms"].items()})
            elif m.get("lag_pct_ms"):
                approx.append(m["lag_pct_ms"])
            n += 1
        if h or not approx:
            return {"batches": n, "exact": True, **percentiles(h, (0.5, 0.9, 0.95, 0.99))}
        # summary fallback: no histograms; report the worst batch's percentile (an upper bound on the
        # merged percentile), labeled as such rather than pretending to be exact
        out = {k: max(a.get(k, 0) for a in approx) for k in ("p50", "p90", "p95", "p99", "max")}
        return {"batches": n, "exact": False, "note": "upper bound: max of per-batch percentiles (no histograms)", **out}

    def batch_series(self, run_id: str) -> list[dict]:
        out = []
        for m in self.manifests(run_id):
            h = Counter({int(k): v for k, v in m.get("lag_hist_ms", {}).items()})
            p = percentiles(h) if h else m.get("lag_pct_ms", {})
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


def _s3_manifests(root: str, run_id: str) -> list[dict]:
    """Manifests from MinIO/S3 via pyarrow. Endpoint/keys from PATHRANK_S3_ENDPOINT /
    PATHRANK_S3_ACCESS_KEY / PATHRANK_S3_SECRET_KEY (defaults: the dev MinIO). [] if unreachable."""
    try:
        from pyarrow import fs as pafs
        ep = urlparse(os.environ.get("PATHRANK_S3_ENDPOINT", "http://localhost:9000"))
        s3 = pafs.S3FileSystem(access_key=os.environ.get("PATHRANK_S3_ACCESS_KEY", "minioadmin"),
                               secret_key=os.environ.get("PATHRANK_S3_SECRET_KEY", "minioadmin"),
                               endpoint_override=ep.netloc, scheme=ep.scheme or "http", region="us-east-1",
                               connect_timeout=2, request_timeout=5)
        u = urlparse(root)
        base = f"{u.netloc}{u.path}".rstrip("/") + f"/_commits/run_id={run_id}"
        infos = s3.get_file_info(pafs.FileSelector(base, allow_not_found=True))
        out = []
        for i in sorted((i for i in infos if i.path.endswith(".json")), key=lambda i: i.path):
            with s3.open_input_stream(i.path) as f:
                out.append(json.loads(f.read()))
        return [m for m in out if m.get("format", "pathrank-commit/1") == "pathrank-commit/1"]
    except Exception:  # noqa: BLE001  (MinIO down = fall back to the run summary)
        return []


def freshness(mtime: float, stale_after_s: float = 300) -> dict:
    age = time.time() - mtime
    return {"last_updated": mtime, "age_s": round(age, 1), "stale": age > stale_after_s}


def bounded_range(start: float, end: float) -> tuple[float, float]:
    if end < start:
        raise ValueError("end before start")
    if end - start > MAX_RANGE_S:
        raise ValueError(f"time range longer than {MAX_RANGE_S // 86400} days")
    return start, end
