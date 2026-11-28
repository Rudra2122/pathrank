# Remaining limitations

- **Unmeasured on the target machine:** everything in the "laptop" column of
  `engineering_evolution.md`. The v1 README throughput and lag numbers are still v1's.
- **Commit protocol:** check-then-write on S3A, so it's safe for one writer per run. Use Delta or
  Iceberg for more than one. No compaction of window partials.
- **Dedup:** only within `dedup_horizon_s` at ingest; older duplicates are found by reconciliation.
  Its cost grows with the horizon.
- **Topology:** single_read gives up failure isolation between bronze and windows. three_queries
  drops late events from windows until `recompute` runs.
- **Kafka/MinIO failure handling:** configured and scripted, not executed.
- **Cluster:** one-host Docker = multi-process, not multi-machine.
- **CPU attribution:** host-level, so it can't name the competing process.
- **Investigator:** rule-based, two real incident types so far, no human labels yet.
- **Cold start:** experiment only; not in the ranker's candidate sources.
- **Security:** prod-like profile validated with `docker compose config` only; analytics API has no auth.
- **GPU:** parity checker exists; no A100 run.
- **Regression gate:** needs a baseline from the dedicated machine and a self-hosted runner.
