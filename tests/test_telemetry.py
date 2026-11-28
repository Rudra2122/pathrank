import json

from prometheus_client import generate_latest

from pathrank.telemetry.registry import StreamingMetrics, observe_many
from pathrank.telemetry.spark_listener import apply_progress, kafka_lag

PROGRESS = {
    "name": "bronze", "batchId": 7, "timestamp": "2026-11-27T10:00:00.000Z", "numInputRows": 150000,
    "inputRowsPerSecond": 150000.0, "processedRowsPerSecond": 127900.0,
    "durationMs": {"triggerExecution": 5200, "addBatch": 4800, "latestOffset": 30},
    "eventTime": {"watermark": "2020-02-12T09:00:00.000Z", "max": "2020-02-12T10:00:00.000Z"},
    "stateOperators": [{"numRowsTotal": 1200, "memoryUsedBytes": 900000, "numRowsDroppedByWatermark": 3}],
    "sources": [{"endOffset": json.dumps({"job-events": {"0": 100, "1": 50}}),
                 "latestOffset": json.dumps({"job-events": {"0": 160, "1": 50}})}],
}


def test_progress_maps_to_metrics():
    m = StreamingMetrics()
    rec = apply_progress(m, PROGRESS)
    assert rec["kafka_lag"] == {"0": 60, "1": 0} and rec["dropped_by_watermark"] == 3
    txt = generate_latest(m.registry).decode()
    assert 'pathrank_kafka_consumer_lag_records{partition="0"} 60.0' in txt
    assert 'pathrank_stream_backlog_growth_rows_per_second{query="bronze"} 22100.0' in txt
    assert 'pathrank_stream_watermark_delay_seconds{query="bronze"} 3600.0' in txt
    assert "pathrank_stream_estimated_drain_seconds -1.0" in txt     # not draining: input > processed
    assert "user" not in txt.split("# HELP")[0]                       # no high-cardinality labels


def test_histogram_bulk_observe_matches_individual():
    a, b = StreamingMetrics(), StreamingMetrics()
    for v, n in ((120, 5), (4000, 3), (9999999, 1)):
        observe_many(a.sink_lag, v, n)
        for _ in range(n):
            b.sink_lag.observe(v)
    pick = lambda m: [l for l in generate_latest(m.registry).decode().splitlines() if l.startswith("pathrank_sink_lag_ms") and "_created" not in l]
    assert pick(a) == pick(b)


def test_kafka_lag_handles_missing_offsets():
    assert kafka_lag({"endOffset": None, "latestOffset": None}) == {}
