# Initial limitations (v1, tag `v1.0-baseline`)

What was wrong with v1, and how each problem was found. Nothing here was discovered by an
experiment that didn't happen.

| # | Limitation | How it was found | Impact |
|---|---|---|---|
| 1 | Producer 1.49M/s vs Spark 127.9K/s at 150K/s offered | v1's own benchmark (README sweep) | producer number ≠ pipeline capacity; backlog +22.1K/s |
| 2 | Duplicates checked by `(partition, offset)` | design review | a producer replay would pass undetected |
| 3 | `batch_id=N` overwrite, no commit record | design review | partial batch visible on crash; reset overwrites an old run |
| 4 | Completeness = row counts | design review | one missing + one extra event passes |
| 5 | Three queries read the same topic | design review, then measured (container: 3× rows read) | redundant reads and parses |
| 6 | No streaming telemetry | design review | bottlenecks not visible while running |
| 7 | Static HTML; docstring claimed an apply funnel | design review (code doesn't build one) | incorrect claim; no investigation workflow |
| 8 | AI only writes notifications | design review | no help with telemetry |
| 9 | No energy measurement | design review | efficiency of operating points unknown |
| 10 | Cold NDCG 0.0009 vs warm 0.0242 | v1's own evaluation | cold users get poor recommendations |
| — | Malformed JSON silently becomes null rows | design review | invalid rows reach aggregates |
| — | Idle-based stop; `max_wait` returned a normal summary | design review | partial benchmark looks successful |
| — | `--reset` deletes without confirmation | design review | accidental data loss |
| — | In-memory quota; graph cap `lambda u: True`; GET with side effects | design review | quota lost on restart, not shared across workers |
| — | `/health` "ok" before artifacts loaded | design review | traffic routed to an unready instance |
| — | Spark/pandas timers covered different work | design review | 2.2× comparison not like-for-like |
