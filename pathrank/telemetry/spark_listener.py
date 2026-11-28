"""StreamingQueryListener -> Prometheus + a durable JSONL progress log (one line per progress event).

The JSONL log is the raw record benchmarks/analyze.py and the analytics API read; Prometheus holds
only aggregates (it is not the event store, ADR-008)."""
from __future__ import annotations

import json
import os
import threading
import time
from datetime import datetime
from pathlib import Path

from ..utils import log


def _ts(s: str | None) -> float | None:
    if not s:
        return None
    return datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()


def kafka_lag(source: dict) -> dict[str, int]:
    """{partition: latestOffset - endOffset} from a Kafka source progress entry."""
    try:
        end, latest = json.loads(source.get("endOffset") or "{}"), json.loads(source.get("latestOffset") or "{}")
    except (TypeError, ValueError):
        return {}
    out = {}
    for topic, parts in latest.items():
        for p, lo in parts.items():
            e = end.get(topic, {}).get(p)
            if e is not None:
                out[str(p)] = max(int(lo) - int(e), 0)
    return out


def apply_progress(m, p: dict) -> dict:
    """Update metrics from one StreamingQueryProgress dict; returns the derived record (also logged)."""
    q = p.get("name") or "unnamed"
    inp = float(p.get("inputRowsPerSecond") or 0.0)
    proc = float(p.get("processedRowsPerSecond") or 0.0)
    m.input_rate.labels(q).set(inp)
    m.processed_rate.labels(q).set(proc)
    m.backlog_growth.labels(q).set(inp - proc)
    m.batch_rows.labels(q).set(float(p.get("numInputRows") or 0))
    d = p.get("durationMs") or {}
    if "triggerExecution" in d:
        m.batch_duration.labels(q).observe(d["triggerExecution"] / 1000)
    for phase in ("addBatch", "getBatch", "latestOffset", "queryPlanning", "walCommit", "commitOffsets"):
        if phase in d:
            m.phase.labels(q, phase).set(d[phase] / 1000)
    et = p.get("eventTime") or {}
    wm, mx = _ts(et.get("watermark")), _ts(et.get("max"))
    if wm is not None and mx is not None:
        m.watermark_delay.labels(q).set(mx - wm)
    rows = mem = dropped = 0
    for so in p.get("stateOperators") or []:
        rows += so.get("numRowsTotal", 0)
        mem += so.get("memoryUsedBytes", 0)
        dropped += so.get("numRowsDroppedByWatermark", 0)
    if p.get("stateOperators"):
        m.state_rows.labels(q).set(rows)
        m.state_mem.labels(q).set(mem)
        m.late_dropped.labels(q).inc(dropped)
    lag = {}
    for src in p.get("sources") or []:
        lag.update(kafka_lag(src))
    if lag and q == "bronze":
        for part, v in lag.items():
            m.kafka_lag.labels(part).set(v)
        tot = sum(lag.values())
        m.kafka_lag_total.set(tot)
        m.drain_eta.set(tot / (proc - inp) if proc > inp and tot else (0 if not tot else -1))
    m.last_progress.labels(q).set(time.time())
    m.batches.labels(q).inc()
    return {"query": q, "batch_id": p.get("batchId"), "timestamp": p.get("timestamp"), "input_rows": p.get("numInputRows"),
            "input_rps": inp, "processed_rps": proc, "duration_ms": d, "watermark": et.get("watermark"),
            "event_time_max": et.get("max"), "state_rows": rows, "state_memory_bytes": mem,
            "dropped_by_watermark": dropped, "kafka_lag": lag}


def attach(spark, metrics, progress_log: Path, sample_every_s: float = 5.0):
    from pyspark.sql.streaming import StreamingQueryListener

    progress_log.parent.mkdir(parents=True, exist_ok=True)
    lock = threading.Lock()

    class Listener(StreamingQueryListener):
        def onQueryStarted(self, event):
            metrics.query_active.labels(event.name or "unnamed").set(1)

        def onQueryProgress(self, event):
            try:
                rec = apply_progress(metrics, json.loads(event.progress.json))
                with lock, open(progress_log, "a") as f:
                    f.write(json.dumps(rec) + "\n")
            except Exception as e:  # noqa: BLE001  (telemetry must never kill the stream)
                log.warning("progress listener: %s", e)

        def onQueryIdle(self, event):
            pass

        def onQueryTerminated(self, event):
            metrics.query_failures.labels("query", "exception" if event.exception else "stopped").inc()

    spark.streams.addListener(Listener())
    t = threading.Thread(target=_sample_jvm, args=(spark, metrics, sample_every_s), daemon=True)
    t.start()


def _sample_jvm(spark, m, every: float) -> None:
    import resource
    while True:
        try:
            jvm = spark._jvm
            mf = jvm.java.lang.management.ManagementFactory
            m.jvm_heap.set(mf.getMemoryMXBean().getHeapMemoryUsage().getUsed())
            for gc in mf.getGarbageCollectorMXBeans():
                m.jvm_gc_seconds.labels(gc.getName()).set(gc.getCollectionTime() / 1000)
            ru = resource.getrusage(resource.RUSAGE_SELF)
            m.proc_cpu.set(ru.ru_utime + ru.ru_stime)
            with open(f"/proc/{os.getpid()}/statm") if os.path.exists(f"/proc/{os.getpid()}/statm") else open(os.devnull) as f:
                parts = f.read().split()
                if len(parts) > 1:
                    m.proc_rss.set(int(parts[1]) * os.sysconf("SC_PAGE_SIZE"))
        except Exception:  # noqa: BLE001  (spark stopped)
            return
        time.sleep(every)
