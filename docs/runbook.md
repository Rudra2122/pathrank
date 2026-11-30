# Runbook

## Stream stalled (`StreamStalled`)
1. `pathrank_stream_query_active` = 0? Check the job log for `query X failed`.
2. Kafka reachable? `kafka-topics.sh --list`. MinIO reachable? `curl :9000/minio/health/live`.
3. Restart the job with the **same** run_id: it resumes from the checkpoint, and committed batches
   are skipped on replay.

## Checkpoint lost
The job refuses to start ("has committed batches but its checkpoint is missing"). Either restore the
checkpoint directory, or set a new `streaming.run_id`. The new run deduplicates every event already
in committed bronze (matched on each event's own event time), so nothing is double-counted. Then run `reconcile`
across both runs.

## CommitConflict
Another process is writing the same run_id, or the checkpoint was replaced. Stop all writers for
that run, then follow "Checkpoint lost".

## Backlog growing (`BacklogGrowing`)
1. Compare `input` vs `processed` rate, and the `addBatch` phase time vs the trigger interval.
2. `python benchmarks/backpressure.py --progress results/streaming/progress.<run>.jsonl` shows peak
   lag and drain time.
3. Short term: lower the producer `--rate` (admission control). Raising `maxOffsetsPerTrigger` only
   changes batch size; it does not slow producers.
4. Watch Kafka retention: offsets older than `log.retention.hours` will be deleted, and the stream
   then fails on purpose (`failOnDataLoss=true`).

## Late events (`LateEventsDropped`)
The events are in bronze; the windows are short. Run `python scripts/streaming.py recompute`, and
consumers read `*_reconciled`.

## Quarantine spike (`QuarantineRateHigh`)
Check `pathrank_sink_rejects_total` by reason. After fixing the producer or schema:
`python scripts/streaming.py quarantine-replay --out data/replay`, then re-publish
`replay.parquet` values to Kafka.

## Redis down (`QuotaStoreUnavailable`)
`/notify` returns 503 (fail closed: nothing is sent); `/recommend` keeps working. Open reservations
expire after `notify.reservation_ttl_s`.

## Reset (destructive)
Only for throwaway local runs: `PATHRANK_ALLOW_RESET=1 python scripts/streaming.py stream --reset
--run-id <run>`. It deletes only that run's checkpoint, commits and outputs.
