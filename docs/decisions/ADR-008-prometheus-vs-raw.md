# ADR-008: Prometheus for aggregates, files for raw records

**Problem.** Telemetry needs both live alerting and exact after-the-fact analysis.

**Alternatives.** Everything in Prometheus (high cardinality, lossy for exact percentiles); everything in files (no alerting); a TSDB plus an event store (more infra).

**Decision.** Prometheus metrics with bounded labels only, and histograms (never per-worker p95 gauges). Exact per-row lag histograms in the commit manifests, plus a progress JSONL from the listener. The analytics API and the investigator read the files.

**Evidence.** Telemetry tests (exact histogram bulk observe, no high-cardinality labels); exact merged percentiles in the API test.

**Disadvantages.** Two sources of truth to keep consistent.

**When I'd change it.** At larger scale: an OLAP store (ClickHouse) for the raw records.
