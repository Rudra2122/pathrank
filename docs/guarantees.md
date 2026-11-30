# What the streaming path guarantees (and what it doesn't)

This is the contract I can defend with tests. Each claim names the test that would fail if the claim
broke. "Tested" means tested in Spark local mode with a Kafka-shaped file source and crash injection
(`tests/chaos/test_stream_recovery.py`), unless it says otherwise. The same failure points against
real Kafka and MinIO containers are scripted in `tests/chaos/compose/` but **have not been run yet**.

## Event identity

- Every event has `event_id = "<dataset_version>:<row_index>"`. `dataset_version` is the first 16 hex
  characters of SHA-256 over `events.parquet`, and `row_index` is the 0-based row in that file.
- The Java producer and Python compute the same id and the same envelope bytes.
  Test: `tests/test_producer_parity.py`.
- Two legitimate events with identical payloads have different ids, because the id is a position,
  not a payload hash. Test: `test_envelope_is_stable_and_ids_distinguish_identical_payloads`.
- A producer restart or replay re-sends the same ids at new Kafka offsets. Test:
  `test_replayed_producer_run_is_deduplicated`.

## Delivery: effectively-once into canonical bronze

The guarantee: for every Kafka offset the producer got an ack for, the corresponding event appears
in committed bronze **exactly once** or in quarantine (with a reason), or it was dropped as a
duplicate of an `event_id` already committed. This holds within the tested durability assumptions:
storage keeps what it acknowledged, and the checkpoint is not lost (see "Checkpoint lost" below).

| Mechanism | What it covers | Test |
|---|---|---|
| Write-once attempt directories + one manifest per micro-batch, created exclusively | A crash before the manifest exists leaves invisible garbage, never a half-visible batch | `test_crash_then_restart_is_exactly_once[before_write/during_write/before_commit]` |
| Manifest exists on replay → offsets compared → skip | Crash after the commit but before Spark's checkpoint commit | `[after_commit]` |
| `event_id` dedup within the batch and against committed bronze rows with the batch's own event times (v2.1: exact for duplicates of any age; work bounded per batch) | Producer replays, duplicate publishes | `test_replayed_producer_run_is_deduplicated`, `test_malformed_duplicate_late_and_future_events` |
| Manifest for a batch already exists with different offsets → `CommitConflict` | A deleted checkpoint, or a second writer using the same run_id | `test_lost_checkpoint_is_refused_then_new_run_dedups`, `test_conflicting_writer_is_detected` |
| Per-batch accounting `input = accepted + quarantined + deduplicated` | No silent disappearance | `reconcile_events` → `accounting_errors` |
| Offset continuity per partition, within and across batches, and coverage of acked offsets | Skipped offsets, a source that read less than was produced | `test_offset_report_detects_gaps_overlaps_holes_and_uncovered` |

**Not guaranteed:**

- A "duplicate" whose event time was changed (same `event_id`, different `ts`) is not caught at
  ingest: v2.1 dedups on the event's own time, because a real duplicate carries its source row's
  time. Reconciliation flags it (payload mismatch / duplicate id). `dedup_horizon_s` > 0 adds slack
  for producers that re-stamp time. (v2.0 looked back 2 days instead: older duplicates were missed,
  and on a time-ordered replay the look-back covered the whole run, so dedup cost grew with run length.)
- On S3A, the exclusive create is check-then-write (`create(overwrite=false)`), not an atomic
  conditional PUT. Two writers racing on the same run and batch in the same millisecond could both
  succeed. Single-writer-per-run is the operating rule, and ADR-003 explains when to move to Delta
  Lake or Iceberg.
- A Kafka broker crash, leader change or network partition with `acks=all` / RF 3 / `min.insync=2`
  is configured but **not yet tested** here (`tests/chaos/compose/run_all.sh`).

## Validation

Every record is accepted or quarantined with exactly one reason (precedence order in
`validation.py`). The Spark expression and an independent pure-Python implementation agree on 23
edge cases: malformed JSON, empty, oversized, unsupported schema version, missing or empty
event_id, missing/null/zero/negative/overflowing/float/string ids, unknown event type, missing ts,
too-old ts, and future ts beyond the producer-skew allowance. Tests: `test_validate_record`,
`test_spark_validator_matches_python_reference`.

Quarantine keeps the original payload (truncated at `max_payload_bytes`, with `payload_bytes` and
`payload_truncated` recorded), plus partition, offset, Kafka timestamp and quarantine time.
`scripts/streaming.py quarantine-replay` re-emits the rows that validate after a fix, keeping their
lineage.

## Late events and windows

| Event condition | Handling |
|---|---|
| On time | Bronze and windows |
| Out of order, within the watermark (1 h) | Bronze and windows |
| Behind the watermark | Bronze only. Counted in `pathrank_stream_rows_dropped_by_watermark_total`; windows fixed by `recompute` |
| ts more than `max_future_skew_s` past ingest | Quarantined (`future_ts`) |
| ts before `min_valid_ts` | Quarantined (`ts_too_old`) |
| Window still open when the stream stops | Reported as provisional (`open_at_end`), not as missing |
| Historical correction | `scripts/streaming.py recompute`: windows rebuilt from canonical bronze in batch |

The watermark follows observed event-time progress, not wall clock. A 1 h watermark does not mean
"anything arriving within an hour is accepted".

Tests: `test_very_late_event_kept_in_bronze_and_fixed_by_recompute` (the stream window is short by
exactly 1, and the recomputed window is exact) and `test_open_windows_are_provisional_not_failures`.

## How I know the output is correct

`scripts/streaming.py reconcile` writes `reconciliation.<run_id>.json`:

- Source event ids vs committed bronze by distributed joins: missing, unexpected, duplicate ids and
  rows, duplicate source ids, and payload mismatches (null-safe on user/item/event/ts).
- Offsets and per-batch accounting (above).
- Windows vs an **independent** pandas reference (integer `floor(ts/3600)` arithmetic, not Spark's
  `window()` that the stream and batch jobs share): duplicate window keys, missing and unexpected
  closed windows, value mismatches, null mismatches, and the event deficit in mismatched windows.

The reconciler itself is tested against deliberately corrupted output: a deleted row, a duplicated
row, a modified payload, a replaced id, and a nulled, deleted, duplicated or replaced window. It must
fail every time (`test_corrupted_bronze_fails_reconciliation`,
`test_window_reference_matches_itself_and_catches_corruption`).

## Run isolation and termination

- Checkpoints, commits and feature outputs are keyed by `streaming.run_id`. One benchmark cannot
  overwrite another.
- `--reset` needs `streaming.allow_reset=true` or `PATHRANK_ALLOW_RESET=1`, and on an s3 sink it
  needs the environment variable. Test: `test_reset_requires_explicit_permission`.
- Continuous mode never stops because the producer is quiet. It stops only on SIGTERM/SIGINT or a
  query failure.
- Benchmark mode stops only when the committed offsets cover the producer's acked offsets
  (`last_offsets` in its summary) and the windowed queries are idle. A timeout exits with code 2
  and `status: incomplete`. Test: `test_benchmark_timeout_is_a_failure`.
- Progress is rebuilt from durable manifests, so a restart doesn't reset counters or the latency
  histogram.
- Queries and the SparkSession are stopped in `finally`, including on failure.

### Checkpoint lost

If a run has commits but no checkpoint, the job refuses to start (it would otherwise renumber batches
from 0). Recovery: restore the checkpoint, or start a new `run_id`. Dedup against committed bronze
makes the new run skip everything already ingested (the test checks that the new run accepts 0
events and deduplicates all 6,000).
