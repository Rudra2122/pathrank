# Root cause analysis

| Limitation | Hypothesis (before measuring) | Evidence | Verdict |
|---|---|---|---|
| Pipeline slower than producer | redundant reads; instrumentation actions; storage I/O | **container stage profile**: dedup 51%, validate 42%, bronze write 6%, lag histogram 1.5%; 3× rows read in three-query mode | redundant reads confirmed; on this machine compute dominates, storage I/O doesn't; instrumentation small (n=3 on/off inconclusive). Laptop + Kafka not measured |
| Offset-based dedup misses replays | offsets identify broker records, not events | replay test: 2,500 re-sent events at new offsets | confirmed |
| Crash can expose partial data | write and checkpoint aren't atomic together | design; the v2 crash tests verify the fix, I didn't run crash tests on v1 | design property (not re-demonstrated on v1) |
| Count checks pass corrupted output | quantity ≠ identity | corrupted fixtures pass a count check, fail the id joins | confirmed |
| Observability proof failed at first | — (unexpected) | per-batch data: batch 0 is 2–3× slower; under CPU contention the storage stage slowed +50% | two analysis bugs: warm-up outlier at n=6; stage time can't separate I/O from CPU starvation. Fixed with warm-up exclusion + CPU attribution |
| First topology CPU numbers implausible | — (unexpected) | 1.3 CPU-s for a 76 s Spark job | `getrusage(RUSAGE_CHILDREN)` misses the JVM grandchild; fixed with process-tree sampling, run discarded |
| Cold-start NDCG low | no history signal; 16.8% retrieval coverage | CI-data experiment only | open: needs OLX |
