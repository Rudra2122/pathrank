# ADR-003: A manifest-commit protocol over Parquet instead of Delta Lake or Iceberg (for now)

**Problem.** The first version overwrote `batch_id=N` directories: a crash could expose a partial batch, and a reset checkpoint renumbered batches and silently overwrote an older run.

**Alternatives.** Delta Lake (transaction log, optimistic concurrency, time travel); Iceberg (catalog-based snapshots); plain Parquet overwrite (the old behavior); a database sink.

**Decision.** A small protocol in `sink.py`: write-once attempt directories, one manifest per (run_id, batch_id) created exclusively, and readers that only read what manifests name. Replays compare Kafka offsets with the existing manifest, and a mismatch raises `CommitConflict`. I chose this because I can test every crash point in this repo; the container I built it in could not download the Delta or Iceberg jars, and an integration I can't run is a claim I can't defend.

**Evidence.** Crash before, during, before-commit and after-commit, a storage error, a lost checkpoint and a conflicting writer all reconcile exactly (`tests/chaos`).

**Disadvantages.** I re-implemented a tiny piece of what Delta gives for free, and only the part I need. On S3A the exclusive create is check-then-write, not an atomic conditional PUT, so it's safe for one writer per run but not for racing writers. There's no compaction, time travel, or schema evolution.

**When I'd change it.** As soon as there's more than one writer per table, or any need for compaction, schema evolution or time travel: move to Delta or Iceberg with a proper catalog or log store, keep event_id dedup (a table format doesn't make a replayed producer idempotent), and keep the reconciliation suite as the acceptance test.
