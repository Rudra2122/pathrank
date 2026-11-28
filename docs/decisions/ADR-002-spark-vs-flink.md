# ADR-002: Spark Structured Streaming instead of Flink

**Problem.** Stateful windowed aggregation plus a batch recompute over the same data, sharing one codebase with the Spark batch parity jobs.

**Alternatives.** Flink (true per-event processing, lower latency, richer state and watermark per key); Kafka Streams (no batch path); plain Python consumers (no state store or checkpointing).

**Decision.** Spark 4.0 micro-batches. The same DataFrame functions run in streaming and in batch (`job_popularity`, `user_activity`), and `dropDuplicatesWithinWatermark` handles dedup in the windowed queries.

**Evidence.** p95 Kafka→storage 8.7 s at 50K/s with a 5 s trigger. The latency floor is the trigger interval plus write time, which is fine for hourly features.

**Disadvantages.** Micro-batch latency (seconds, not milliseconds). In local mode the driver is a single point of failure. The `ads/` path already uses Flink for the CTR job, so I run two engines.

**When I'd change it.** If a requirement needs sub-second latency, or per-key event-time timers, I'd move the windowed features to Flink and keep Spark for the batch recompute.
