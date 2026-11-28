"""Typed, read-only, bounded tools over telemetry. No shell, no free-form SQL, allowlisted metrics."""
from __future__ import annotations

from dataclasses import dataclass, field

from ...analytics.regressions import detect_regression
from .guardrails import sanitize

# metric -> (unit, higher_is_worse, description)
METRICS = {
    "p95_latency_ms": ("ms", True, "Kafka -> storage p95 latency per batch"),
    "storage_write_s": ("s", True, "storage stages per batch (bronze + quarantine + partial writes)"),
    "compute_s": ("s", True, "compute stages per batch (validation + dedup)"),
    "batch_write_s": ("s", True, "whole sink time per batch (start -> data durable)"),
    "external_cpu_pct": ("%", True, "host CPU used by processes outside the pipeline during a batch"),
    "pipeline_cpu_pct": ("%", False, "CPU used by the pipeline's own processes during a batch"),
    "consumer_lag": ("records", True, "Kafka consumer lag (sum over partitions)"),
    "processed_rps": ("rows/s", False, "processed rows per second"),
    "input_rps": ("rows/s", True, "offered rows per second"),
    "cpu_util_pct": ("%", True, "executor CPU utilization"),
    "gc_time_s": ("s", True, "JVM GC time per batch"),
    "state_memory_mb": ("MB", True, "state store memory"),
    "quarantine_rate_pct": ("%", True, "quarantined / input rows"),
}
MAX_POINTS = 10_000


class Telemetry:
    """Interface the investigator uses. Each method returns (before, after) samples or None if absent."""

    def series(self, metric: str): ...
    def partition_lag(self): ...
    def deployments(self) -> list[str]: ...


@dataclass
class ScenarioTelemetry(Telemetry):
    data: dict
    partitions: dict | None = None
    deploy_notes: list = field(default_factory=list)
    fail: bool = False

    def series(self, metric):
        if self.fail:
            raise ConnectionError("telemetry backend unavailable")
        v = self.data.get(metric)
        return None if v is None else (list(v[0])[:MAX_POINTS], list(v[1])[:MAX_POINTS])

    def partition_lag(self):
        return self.partitions

    def deployments(self):
        return list(self.deploy_notes)


BATCH_KEYS = {"p95_latency_ms": "p95_ms", "storage_write_s": "storage_s", "compute_s": "compute_s",
              "batch_write_s": "write_s", "external_cpu_pct": "external_cpu_pct", "pipeline_cpu_pct": "pipeline_cpu_pct"}


class RunTelemetry(Telemetry):
    """Two real runs (baseline vs candidate) from the analytics RunStore. The first `warmup_batches`
    micro-batches of each run are excluded (JVM/JIT warm-up and first-file scans make batch 0 2-3x
    slower than steady state; with few batches that outlier alone can hide a real regression)."""

    def __init__(self, store, baseline_run: str, run: str, baseline_store=None, warmup_batches: int = 1):
        self.s, self.a, self.b = store, baseline_run, run
        self.sa = baseline_store or store
        self.warmup = warmup_batches

    def _batches(self, store, run, key):
        return [x[key] for x in store.batch_series(run)[self.warmup:] if x.get(key) is not None]

    def series(self, metric):
        key = BATCH_KEYS.get(metric)
        if key:
            a, b = self._batches(self.sa, self.a, key), self._batches(self.s, self.b, key)
            return (a, b) if a and b else None
        if metric == "quarantine_rate_pct":
            f = lambda st, r: [100 * x["quarantined"] / x["input"] for x in st.batch_series(r) if x.get("input")]
            a, b = f(self.sa, self.a), f(self.s, self.b)
            return (a, b) if a and b else None
        prog = {"consumer_lag": lambda r: sum(r["kafka_lag"].values()) if r["kafka_lag"] else None,
                "processed_rps": lambda r: r["processed_rps"], "input_rps": lambda r: r["input_rps"],
                "state_memory_mb": lambda r: r["state_memory_bytes"] / 1e6 if r["state_memory_bytes"] else None}.get(metric)
        if prog:
            a = [v for v in map(prog, self.sa.progress(self.a, "bronze" if metric != "state_memory_mb" else None)) if v is not None]
            b = [v for v in map(prog, self.s.progress(self.b, "bronze" if metric != "state_memory_mb" else None)) if v is not None]
            return (a, b) if a and b else None
        return None                                  # cpu/gc: not in the run files (Prometheus only)

    def partition_lag(self):
        def last(r):
            p = [x for x in self.s.progress(r, "bronze") if x["kafka_lag"]]
            return p[-1]["kafka_lag"] if p else None
        a, b = last(self.a), last(self.b)
        return {"before": a, "after": b} if a and b else None

    def deployments(self):
        return []


def compare_metric(t: Telemetry, metric: str) -> dict:
    if metric not in METRICS:
        raise ValueError(f"metric {metric!r} not allowlisted")
    unit, worse_up, desc = METRICS[metric]
    s = t.series(metric)
    if s is None:
        return {"metric": metric, "available": False}
    r = detect_regression(s[0], s[1], higher_is_worse=worse_up)
    return {"metric": metric, "unit": unit, "description": desc, "available": True, "higher_is_worse": worse_up, **r}


def deployment_notes(t: Telemetry) -> tuple[list[str], int]:
    notes, flagged = [], 0
    for n in t.deployments()[:20]:
        s, f = sanitize(n)
        notes.append(s)
        flagged += f
    return notes, flagged
