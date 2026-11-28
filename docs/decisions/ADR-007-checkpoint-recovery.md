# ADR-007: Checkpoints, run ids and termination

**Problem.** Local checkpoints, in-memory counters, idle-based termination and an unguarded `--reset` could lose progress, end runs early, or delete data.

**Alternatives.** Keep idle termination (wrong: a producer pause ends the run); rely on Spark's checkpoint alone for benchmark progress (it resets with the process).

**Decision.** Per-run checkpoint paths (s3a:// on the cluster profile). Continuous vs benchmark modes; benchmark completion is defined by committed offsets covering acked offsets; a timeout is exit 2. Summaries are rebuilt from durable manifests. Reset is double-guarded. Cleanup happens in `finally`.

**Evidence.** Timeout, reset and lost-checkpoint tests.

**Disadvantages.** Benchmark mode needs the producer's summary (last_offsets) to define 'done'.

**When I'd change it.** —
