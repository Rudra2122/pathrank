"""Single source of truth for metric documentation. docs/metric_catalog.md is generated from this
(python -m pathrank.analytics.metric_catalog) and tests/test_analytics.py fails if a registered
metric is missing here."""
from __future__ import annotations

# name: (unit, definition, interval, labels, aggregation, alert)
CATALOG = {
    "pathrank_stream_input_rows_per_second": ("rows/s", "rows arriving at the source per Spark's progress", "per trigger", "query", "last", "BacklogGrowing"),
    "pathrank_stream_processed_rows_per_second": ("rows/s", "rows processed per trigger", "per trigger", "query", "last", "BacklogGrowing"),
    "pathrank_stream_batch_duration_seconds": ("s", "triggerExecution duration", "per trigger", "query", "histogram_quantile over sum by le", "-"),
    "pathrank_stream_trigger_phase_seconds": ("s", "addBatch / latestOffset / walCommit / ... durations", "per trigger", "query, phase", "last", "-"),
    "pathrank_stream_batch_input_rows": ("rows", "rows in the last micro-batch", "per trigger", "query", "last", "-"),
    "pathrank_stream_watermark_delay_seconds": ("s", "max event time - watermark", "per trigger", "query", "last", "-"),
    "pathrank_stream_state_rows": ("rows", "state store rows (dedup + window state)", "per trigger", "query", "last", "StateStoreGrowing"),
    "pathrank_stream_state_memory_bytes": ("bytes", "state store memory", "per trigger", "query", "last", "StateStoreGrowing"),
    "pathrank_stream_rows_dropped_by_watermark_total": ("rows", "late rows not aggregated (still in bronze)", "per trigger", "query", "increase()", "LateEventsDropped"),
    "pathrank_kafka_consumer_lag_records": ("records", "Spark progress latestOffset - endOffset (read 0 in the cluster chaos run: use broker lag)", "per trigger", "partition", "last", "-"),
    "pathrank_kafka_consumer_lag_records_total": ("records", "sum of the progress-based partition lag", "per trigger", "-", "last", "-"),
    "pathrank_kafka_broker_lag_records": ("records", "broker endOffsets - committed end offset", "every 5 s", "partition", "last; max over partitions for skew", "PartitionSkew"),
    "pathrank_kafka_broker_lag_records_total": ("records", "sum of broker-measured partition lag", "every 5 s", "-", "last", "ConsumerLagHigh"),
    "pathrank_stream_backlog_growth_rows_per_second": ("rows/s", "input - processed rate", "per trigger", "query", "avg_over_time", "BacklogGrowing"),
    "pathrank_stream_estimated_drain_seconds": ("s", "lag / (processed - input); -1 when not draining", "per trigger", "-", "last", "-"),
    "pathrank_stream_last_progress_timestamp_seconds": ("unix s", "freshness: when progress was last reported", "per trigger", "query", "max", "StreamStalled"),
    "pathrank_stream_batches_total": ("batches", "completed micro-batches", "per trigger", "query", "rate()", "-"),
    "pathrank_stream_query_active": ("bool", "1 while running", "event", "query", "last", "-"),
    "pathrank_stream_query_terminations_total": ("count", "query stops by kind", "event", "query, kind", "increase()", "-"),
    "pathrank_sink_rows_total": ("rows", "rows by outcome (accepted/quarantined/deduplicated)", "per batch", "outcome", "rate()", "QuarantineRateHigh"),
    "pathrank_sink_rejects_total": ("rows", "quarantined rows by reason (bounded enum)", "per batch", "reason", "rate()", "QuarantineRateHigh"),
    "pathrank_sink_lag_ms": ("ms", "Kafka record CreateTime -> data files durable", "per batch (exact per row)", "-", "histogram_quantile over sum by le", "SinkLatencyP95High"),
    "pathrank_sink_negative_lag_rows_total": ("rows", "rows with negative lag (clock skew)", "per batch", "-", "increase()", "ClockSkew"),
    "pathrank_sink_batch_write_seconds": ("s", "validate + dedup + write + commit", "per batch", "-", "histogram_quantile", "-"),
    "pathrank_sink_replayed_batches_total": ("batches", "already-committed batches skipped after restart", "event", "-", "increase()", "-"),
    "pathrank_jvm_heap_used_bytes": ("bytes", "driver heap used", "5 s", "-", "last", "-"),
    "pathrank_jvm_gc_seconds_total": ("s", "cumulative GC time", "5 s", "collector", "rate()", "-"),
    "pathrank_process_rss_bytes": ("bytes", "python driver RSS", "5 s", "-", "last", "-"),
    "pathrank_process_cpu_seconds_total": ("s", "python driver CPU time", "5 s", "-", "rate()", "-"),
    "pathrank_requests_total": ("requests", "API requests by route template + status (all statuses)", "per request", "endpoint, status", "rate()", "ApiErrorRate"),
    "pathrank_latency_seconds": ("s", "API latency, success and failure", "per request", "endpoint", "histogram_quantile over sum by le", "ApiLatencyP95"),
    "pathrank_inflight_requests": ("requests", "in flight", "per request", "-", "max", "-"),
    "pathrank_ready": ("bool", "readiness", "per /health call", "-", "min", "ApiNotReady"),
    "pathrank_quota_ops_total": ("ops", "reserve/commit/release outcomes", "per request", "op, result", "increase()", "QuotaStoreUnavailable"),
    "pathrank_agent_runs_total": ("runs", "agent outcomes", "per request", "status", "increase()", "LlmFallbackRate"),
    "pathrank_notifications_total": ("decisions", "send / skip", "per request", "decision", "rate()", "-"),
    "pathrank_top1_score": ("score", "ranker score of the top recommendation", "per request", "-", "histogram", "-"),
}


def markdown() -> str:
    lines = ["# Metric catalog", "", "Generated from `pathrank/analytics/metric_catalog.py`. Labels are bounded sets only.",
             "Missing vs zero: use the `*_last_progress_timestamp_seconds` freshness series and `absent()`.", "",
             "| Metric | Unit | Definition | Interval | Labels | Aggregation | Alert |", "|---|---|---|---|---|---|---|"]
    for k, (u, d, i, lab, agg, al) in CATALOG.items():
        lines.append(f"| `{k}` | {u} | {d} | {i} | {lab} | {agg} | {al} |")
    return "\n".join(lines) + "\n"


if __name__ == "__main__":
    from pathlib import Path
    Path("docs/metric_catalog.md").write_text(markdown())
