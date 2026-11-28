# Benchmark methodology

## What each existing README number actually measures

| Number | Experiment | Boundary | Caveat |
|---|---|---|---|
| 1.487M events/s | producer only, max rate, 12 partitions, 1 broker | first send → last ack (`producer.flush()`) | 1 broker, so `acks=all` is cheap; no consumer running |
| 127.9K events/s | stream, 150K/s offered, 1 s trigger | Spark's processedRowsPerSecond | backlog grows: this is capacity under overload, not sustained throughput |
| p95 8.7 s | 5M events at 50K/s, 5 s trigger | Kafka CreateTime → driver clock when the Parquet write returned | one run; same host, so one clock |
| Spark 102 s vs pandas 46 s | batch as-of features, full data | **the old timers were not equivalent** (see below) | |

These are separate experiments. None of them is "end-to-end pipeline throughput".

## Fixed in v2

- **Throughput window**: the old `rows_per_s` ran from the first foreachBatch callback to the last
  Parquet commit. It is now named `accepted_per_s_in_sink_window`. Producer-to-storage wall time is
  measured by `benchmarks/run_end_to_end.py` (process start → reconciled).
- **Instrumentation cost**: the per-row lag histogram costs an extra Spark job per batch.
  `streaming.instrument=false` turns it off, and `benchmarks/run_instrumentation.py` measures on vs
  off, interleaved.
- **Clock semantics**: lag = driver wall clock when the data files are durable − Kafka record
  timestamp (CreateTime, set by the producer). On the laptop everything shares one clock. On a
  cluster, NTP skew adds directly to lag. Negative values are counted
  (`pathrank_sink_negative_lag_rows_total`) and kept in the histogram, not clipped.
- **Spark vs pandas**: both timers now cover read → compute 4 features → write Parquet. Spark is
  reported cold and warm, with pandas peak RSS. The old Spark timer excluded the count and
  collect; the old pandas timer excluded the write.
- **Durability of results**: summaries are rebuilt from commit manifests, so a crashed process
  doesn't lose the histogram.

## Protocol

1. Manifest per repetition (`benchmarks/common.py`): git commit and dirty flag, dataset SHA-256,
   hardware (sysctl on macOS), Java, Docker and PySpark versions, the full config, the exact command.
2. ≥5 repetitions per point, interleaved across configurations so thermal and background drift hit
   all of them equally.
3. Report every value, the median, IQR, CV, and a bootstrap 95% CI for the median
   (`benchmarks/analyze.py`). A difference counts only if its CI excludes 0.
4. Every run must also pass `reconcile`. A fast run that lost data is not a result.
5. Thermal state: note `pmset -g therm`, run cold and after a 10 min soak.
6. Shared CI runners are for smoke tests only. Performance gates need dedicated hardware.

## Experiments

`benchmarks/configs/`: end_to_end_50k, sustained_30min, overload_recovery, trigger_sweep,
instrumentation (Kafka), scaling (cluster profile; "multi-process single host" unless it runs on
separate machines), power_matrix. **None of these have been run yet in v2.** The only executed run
is `instrumentation_container_smoke` in the 2-core dev container, which shows the harness works,
not laptop performance.
