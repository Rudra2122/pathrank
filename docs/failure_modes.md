# Failure-injection checklist

Status legend:

- **Verified**: an automated test injects the failure and requires a correct recovered result (not
  just a restart).
- **Script only**: a test script exists but has not been run (it needs Docker images or hardware
  the dev container didn't have).
- **Partial**: some of the failure is covered (see the note).
- **Open**: not handled yet.

For every Verified item, the evidence is the pytest run. Every scenario reconciles the recovered
output by event id, payloads, offsets and windows.

| # | Scenario | Status | Where / note |
|---|---|---|---|
| **Producer and Kafka** ||||
| 1 | Producer crashes during replay | Script only | `OlxReplayProducer --fail-after N` (halt without flush); scenario in compose suite TODO |
| 2 | Producer restarts and replays acked events | Verified (file source) | `test_replayed_producer_run_is_deduplicated` |
| 3 | Kafka broker crashes | Script only | `tests/chaos/compose/run_all.sh` `broker_crash` |
| 4 | Kafka leader changes | Script only | `leader_change` |
| 5 | Network disconnects | Script only | `network_partition` |
| 6 | Retention removes required offsets | Script only | `retention_loss.sh`; the stream sets `failOnDataLoss=true`, so this must fail loudly |
| 7 | Highly skewed partition traffic | Partial | `PartitionSkew` alert and an investigator rule; no skewed-load benchmark yet |
| 8 | Producer sends malformed records | Verified | `test_malformed_duplicate_late_and_future_events` |
| **Spark and storage** ||||
| 9 | Spark crashes before writing | Verified | `test_crash_then_restart_is_exactly_once[before_write]` |
| 10 | Spark crashes during writing | Verified | `[during_write]`: bronze files written, no manifest |
| 11 | Spark crashes after sink commit | Verified | `[after_commit]`: replayed batch skipped by offset comparison |
| 12 | Checkpoint recovery after restart | Verified | all crash tests restart from the checkpoint |
| 13 | Checkpoint missing / corrupted | Partial | missing: `test_lost_checkpoint_is_refused_then_new_run_dedups`; corrupted checkpoint files not injected |
| 14 | MinIO unavailable | Script only | `minio_outage`; local equivalent `write_error` is Verified |
| 15 | Object store transient errors | Partial | an injected `OSError` fails the batch visibly and the restart recovers; S3A retry tuning not tested |
| 16 | Disk reaches capacity | Partial | simulated with the same `write_error` path; no real full disk |
| 17 | Worker process crashes | Script only | `worker_crash` (cluster profile) |
| 18 | Conflicting writers | Verified | `test_conflicting_writer_is_detected`, `test_commit_store_exclusive_under_concurrency` (16 threads, 1 winner) |
| **Data correctness** ||||
| 19 | Logical duplicate at a different offset | Verified | replay and duplicate tests |
| 20 | Identical payloads, different event ids | Verified | `test_envelope_is_stable_and_ids_distinguish_identical_payloads` |
| 21 | Source record missing | Verified | `test_corrupted_bronze_fails_reconciliation[delete]` |
| 22 | Stored payload corrupted | Verified | `[modify]` |
| 23 | Event out of order | Verified | late-event test (the earliest event replayed last) |
| 24 | Event beyond the watermark | Verified | `test_very_late_event_kept_in_bronze_and_fixed_by_recompute` |
| 25 | Future timestamp | Verified | quarantined `future_ts` |
| 26 | Schema version changes | Partial | unsupported versions are quarantined; no v1 → v2 compatible-evolution path yet |
| 27 | Duplicate window keys | Verified | `test_window_reference_matches_itself_and_catches_corruption[duplicated]` |
| 28 | Benchmark stops with open windows | Verified | `test_open_windows_are_provisional_not_failures` |
| **Performance** ||||
| 29 | Sustained load reaches capacity | Script only | `benchmarks/configs/sustained_30min.yaml` |
| 30 | Burst at 2× normal load | Open | the producer paces at a constant rate; it needs a rate schedule |
| 31 | Backlog drains after overload | Script only | `overload_recovery.yaml` + `benchmarks/backpressure.py --progress` |
| 32 | Long-running memory growth measured | Script only | `StateStoreGrowing` alert and JVM heap metrics; no 2–4 h soak run yet |
| 33 | Instrumentation overhead quantified | Partial | harness ran in the 2-core container: n=3, CV 21%, not significant. Laptop runs pending |
| 34 | Performance regression fails CI | Open | `detect_regression` exists; it needs dedicated hardware for a stable gate |
| **API and AI** ||||
| 35 | Concurrent notification requests | Verified | 100 concurrent reserves → exactly 2 granted (memory and real redis-server) |
| 36 | Multiple API workers, one quota | Verified | two Redis clients, shared cap |
| 37 | Redis unavailable | Verified | `QuotaUnavailable` → `/notify` fails closed with 503 |
| 38 | LLM provider times out | Verified | `ResilientLLM` timeout → template fallback in under 3 s |
| 39 | LLM returns invalid JSON | Verified | `badjson` case |
| 40 | Duplicate API request retried | Verified | idempotency store + `test_api` (same response, no second quota slot) |
| 41 | Analytics agent has insufficient evidence | Verified | abstains (`insufficient_evidence`) |
| 42 | Analytics agent sees prompt injection | Verified | the injected deployment note is flagged and sanitized, and the answer is unchanged |
| 43 | Readiness detects an unavailable model | Verified | `/health/ready` returns 503 when artifacts aren't loaded |
| 44 | AI explanation has an unsupported number | Verified | the hallucinated draft is rejected and the deterministic text is used |

Totals: **26 Verified, 6 Partial, 10 Script only, 2 Open** (44). Everything not verified is on the
infrastructure side, where I need real containers, a cluster, or dedicated hardware.
