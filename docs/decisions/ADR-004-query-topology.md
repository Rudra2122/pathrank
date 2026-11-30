# ADR-004: Three independent streaming queries (for now)

**Problem.** The bronze sink and two windowed aggregations all read the same topic. Every query re-reads and re-parses Kafka.

**Alternatives.** (a) Keep three queries with separate checkpoints. (b) Merge into one `foreachBatch`: this breaks the hourly windows unless I keep state across batches myself, because foreachBatch sees one micro-batch at a time. (c) Ingest once into bronze, then derive the windows from bronze with a second stream (the reviewer's preference).

**Decision.** (a) for now, with the aggregates fed only by validated, deduplicated events, and (c) as the next step, since bronze is now canonical and committed.

**Evidence.** Not benchmarked yet: the comparison needs Kafka runs (benchmarks/configs/trigger_sweep.yaml covers the setup). The README's ~128K/s ceiling is the current number.

**Disadvantages.** 3× Kafka reads and parses. Each query recovers independently, so a failure in one doesn't block the others (failure isolation).

**When I'd change it.** If the trigger_sweep runs show that parsing or reads dominate the micro-batch time.

**Update (v2.1, after the M3 runs): single_read is now the default.** On the M3 with Kafka (v2.0
code), three_queries at 50K/s had p95 lag 235–426 s and fell behind at ~16.6K/s under overload;
single_read had p95 10.5–13.8 s on 2M events at 50K/s and ~106K/s median under overload (v1's
uninstrumented ceiling was ~128K/s). At 10K/s single_read also used ~17% less energy per committed
event (ADR-012). The cost is the one I listed above: bronze and the windows now fail together.
three_queries stays available (`streaming.topology=three_queries`).
