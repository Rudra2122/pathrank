"""Prometheus metrics for the streaming job (docs/metric_catalog.md has unit/definition/alert per metric).

Rules this module follows:
  - labels are bounded sets only: query name, Kafka partition, outcome, reject reason, phase.
    Never user ids, event ids or paths.
  - latency is exported as a histogram (buckets), never as a per-worker p95 gauge, so percentiles
    can be computed over the merged distribution (histogram_quantile over sum by le).
  - "no data" is distinguishable from zero: pathrank_stream_last_progress_timestamp_seconds tells
    whether the series is fresh; alerts fire on staleness.
"""
from __future__ import annotations

from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram, start_http_server

# up to 1 h: v2.0 stopped at 300 s, so every p95/p99 above 5 min was drawn as exactly "5 min" in
# Grafana (histogram_quantile can't go past the last finite bucket; seen in the broker-crash chaos run)
LAG_BUCKETS_MS = (100, 250, 500, 1000, 2000, 3000, 5000, 7500, 10000, 15000, 20000, 30000, 60000, 120000, 300000,
                  600000, 900000, 1800000, 3600000)


def observe_many(h: Histogram, value: float, count: int) -> None:
    """Add `count` observations of `value` (the sink has an exact value -> count histogram per batch)."""
    if count <= 0:
        return
    try:                                       # prometheus_client internals, stable since 0.8
        for i, bound in enumerate(h._upper_bounds):
            if value <= bound:
                h._buckets[i].inc(count)
                break
        h._sum.inc(value * count)
    except AttributeError:                     # fallback: correct but slow
        for _ in range(count):
            h.observe(value)


class StreamingMetrics:
    def __init__(self, registry: CollectorRegistry | None = None):
        r = self.registry = registry or CollectorRegistry()
        q = ["query"]
        self.input_rate = Gauge("pathrank_stream_input_rows_per_second", "rows/s arriving at the source", q, registry=r)
        self.processed_rate = Gauge("pathrank_stream_processed_rows_per_second", "rows/s processed", q, registry=r)
        self.batch_duration = Histogram("pathrank_stream_batch_duration_seconds", "trigger execution time", q,
                                        buckets=(0.5, 1, 2, 3, 5, 7.5, 10, 15, 20, 30, 60, 120), registry=r)
        self.phase = Gauge("pathrank_stream_trigger_phase_seconds", "time per micro-batch phase", q + ["phase"], registry=r)
        self.batch_rows = Gauge("pathrank_stream_batch_input_rows", "rows in the last micro-batch", q, registry=r)
        self.watermark_delay = Gauge("pathrank_stream_watermark_delay_seconds",
                                     "max event time seen - watermark (event-time slack held open)", q, registry=r)
        self.state_rows = Gauge("pathrank_stream_state_rows", "rows in the state store", q, registry=r)
        self.state_mem = Gauge("pathrank_stream_state_memory_bytes", "state store memory", q, registry=r)
        self.late_dropped = Counter("pathrank_stream_rows_dropped_by_watermark_total",
                                    "rows later than the watermark (kept in bronze, not in windows)", q, registry=r)
        self.kafka_lag = Gauge("pathrank_kafka_consumer_lag_records", "latest offset - processed end offset",
                               ["partition"], registry=r)
        self.kafka_lag_total = Gauge("pathrank_kafka_consumer_lag_records_total", "sum over partitions", registry=r)
        # measured against the BROKER's end offsets (a Kafka consumer on the driver polls endOffsets), not
        # Spark's progress: the progress-based gauge read 0 for the whole cluster chaos run while the
        # stream was minutes behind, so Spark's reported latestOffset is not a usable broker view here
        self.broker_lag = Gauge("pathrank_kafka_broker_lag_records", "broker end offset - committed offset",
                                ["partition"], registry=r)
        self.broker_lag_total = Gauge("pathrank_kafka_broker_lag_records_total", "sum over partitions", registry=r)
        self.backlog_growth = Gauge("pathrank_stream_backlog_growth_rows_per_second", "input - processed rate", q, registry=r)
        self.drain_eta = Gauge("pathrank_stream_estimated_drain_seconds",
                               "lag / (processed - input) when draining; -1 when not draining", registry=r)
        self.last_progress = Gauge("pathrank_stream_last_progress_timestamp_seconds", "unix time of last progress", q,
                                   registry=r)
        self.batches = Counter("pathrank_stream_batches_total", "completed micro-batches", q, registry=r)
        self.query_active = Gauge("pathrank_stream_query_active", "1 while the query runs", q, registry=r)
        self.query_failures = Counter("pathrank_stream_query_terminations_total", "terminations", q + ["kind"], registry=r)
        # sink / data quality
        self.sink_rows = Counter("pathrank_sink_rows_total", "rows by outcome", ["outcome"], registry=r)
        self.rejects = Counter("pathrank_sink_rejects_total", "quarantined rows by reason", ["reason"], registry=r)
        self.sink_lag = Histogram("pathrank_sink_lag_ms", "Kafka record timestamp -> data durable in storage",
                                  buckets=LAG_BUCKETS_MS, registry=r)
        self.negative_lag = Counter("pathrank_sink_negative_lag_rows_total", "clock-skew indicator", registry=r)
        self.write_seconds = Histogram("pathrank_sink_batch_write_seconds", "validate+dedup+write+commit per batch",
                                       buckets=(0.5, 1, 2, 3, 5, 7.5, 10, 15, 30, 60), registry=r)
        self.replayed_batches = Counter("pathrank_sink_replayed_batches_total",
                                        "batches skipped because already committed (crash recovery)", registry=r)
        # JVM / process
        self.jvm_heap = Gauge("pathrank_jvm_heap_used_bytes", "driver JVM heap used", registry=r)
        self.jvm_gc_seconds = Gauge("pathrank_jvm_gc_seconds_total", "driver cumulative GC time", ["collector"], registry=r)
        self.proc_rss = Gauge("pathrank_process_rss_bytes", "python driver RSS", registry=r)
        self.proc_cpu = Gauge("pathrank_process_cpu_seconds_total", "python driver CPU time", registry=r)

    @classmethod
    def serve(cls, port: int) -> "StreamingMetrics":
        m = cls()
        start_http_server(port, registry=m.registry)
        return m

    def observe_batch(self, manifest: dict) -> None:
        c = manifest["counts"]
        for k in ("accepted", "quarantined", "deduplicated"):
            self.sink_rows.labels(k).inc(c.get(k, 0))
        for reason, n in manifest.get("reject_reasons", {}).items():
            self.rejects.labels(reason).inc(n)
        for lag, n in manifest.get("lag_hist_ms", {}).items():
            observe_many(self.sink_lag, float(lag), int(n))
        self.negative_lag.inc(manifest.get("negative_lag_rows", 0))
        self.write_seconds.observe((manifest["durable_ms"] - manifest["started_ms"]) / 1000)
